# Simulating throttling and failures

*Newer than 0.4.0: in the `edge` image until the next release.*

By default stratus never throttles and never fails on its own: a table with one write capacity
unit takes any number of writes, and no call answers `InternalServerError`. That keeps tests
fast and repeatable, and leaves the code that handles those answers untested. Two things, both
off unless you ask for them, let a test reach it:

| | What it does | Use it to test |
|---|---|---|
| [Capacity enforcement](#capacity-enforcement) | DynamoDB and Kinesis refuse what exceeds the capacity of a table, an index or a shard, as AWS does | that a load fits the provisioned throughput; `UnprocessedItems` and `FailedRecordCount` handling |
| [Fault injection](#fault-injection) | the calls a rule matches fail with the error you choose, or answer late, in any service | retries, back-off, timeouts, dead-letter paths, what the user sees when AWS is down |

Without either, nothing changes.

## Capacity enforcement

```sh
stratus -manifest stratus.yaml -enforce-capacity
```

| Where | How |
|---|---|
| Command line, Docker | `-enforce-capacity` |
| `stratustest` | `stratustest.WithCapacityEnforcement()` |
| Testcontainers | `stratus.WithCapacityEnforcement()` |

With it on, `/_stratus/ready` also says `"capacity": "enforce"`.

### DynamoDB

A table in the `PROVISIONED` billing mode, and each of its global secondary indexes, has a budget
of read and of write capacity units. A budget fills at the table's or the index's
`ReadCapacityUnits` or `WriteCapacityUnits` a second and keeps what is unused for up to 300
seconds, DynamoDB's
[burst capacity](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/burst-adaptive-capacity.html).
A request draws what `ReturnConsumedCapacity` reports for it: a write also draws on every global
secondary index it changes, and a `Query` or `Scan` of an index draws on the index.

| Request | When a budget it needs is used up |
|---|---|
| `PutItem`, `UpdateItem`, `DeleteItem`, `GetItem`, `Query`, `Scan` | `ProvisionedThroughputExceededException` (HTTP 400), with `ThrottlingReasons` naming the table or the index: `TableWriteProvisionedThroughputExceeded`, `IndexReadProvisionedThroughputExceeded` and so on |
| `BatchWriteItem` | the writes there was no capacity for come back in `UnprocessedItems`; the call fails with `ProvisionedThroughputExceededException` only when none of its writes got through |
| `BatchGetItem` | likewise, with `UnprocessedKeys` |
| `TransactWriteItems`, `TransactGetItems` | `TransactionCanceledException`, the `CancellationReasons` of the throttled items carrying the code `ProvisionedThroughputExceeded`; nothing is written |

- A table in the `PAY_PER_REQUEST` mode is never throttled.
- `UpdateTable` changes the rate at once: more throughput, or a switch to `PAY_PER_REQUEST`,
  ends the throttling.
- A new table starts with one second's worth of capacity, and saves up from there.
- A request is let in when its budgets are not used up, and then takes what it consumed, even
  more than was left: a `Scan` of 100 read units on a new table of 5 succeeds, and the reads
  after it are throttled for the 19 seconds it takes to pay that back. DynamoDB does
  not document its admission rule; this one never refuses a single request for being too large,
  as DynamoDB does not.

!!! note "The AWS SDKs retry throttling"
    An SDK retries a `ProvisionedThroughputExceededException` several times, with back-off,
    before it returns the error. A test that wants to see the error sets the client's attempts
    to 1 (`RetryMaxAttempts` in the SDK for Go v2); a test of the application's own handling
    leaves them as production has them.

Not modelled: partitions, so no hot-partition throttling and no adaptive capacity; the limits of
on-demand tables (their previous peak, account quotas); auto scaling; the per-day limit of
throughput decreases.

### Kinesis

Each shard of a stream in the `PROVISIONED` mode has the
[limits](https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html) Kinesis
gives it. Kinesis keeps no unused capacity: a limit is a second's worth, refilled continuously.

| Limit of a shard | Beyond it |
|---|---|
| 1,000 records a second written | `PutRecord` fails with `ProvisionedThroughputExceededException` (HTTP 400). `PutRecords` succeeds: the records that did not fit carry `ErrorCode` `ProvisionedThroughputExceededException` and an `ErrorMessage` in place of a sequence number, and `FailedRecordCount` counts them |
| 1 MiB a second written, partition keys included | the same |
| 5 `GetRecords` calls a second | `ProvisionedThroughputExceededException` |
| 2 MiB a second read with `GetRecords` | a call may return up to 10 MiB; the calls after it fail with `ProvisionedThroughputExceededException` until the shard is back within its 2 MiB a second: 4 seconds after a full 10 MiB, where Kinesis says the next 5 seconds |
| 5 `GetShardIterator` calls a second | `ProvisionedThroughputExceededException` |

- A stream in the `ON_DEMAND` mode is never throttled. Kinesis throttles one only when its
  [write traffic more than doubles its previous peak within 15 minutes](https://docs.aws.amazon.com/streams/latest/dev/how-do-i-size-a-stream.html),
  which stratus does not model.
- Only API calls count. What stratus reads itself, as a Lambda event source mapping or an
  EventBridge target does, and `SubscribeToShard`, is not limited.
- The rate limits of the control operations (`CreateStream`, `DescribeStream`…) are not
  emulated: inject a `LimitExceededException` [fault](#fault-injection) to test them.

## Fault injection

A fault is a rule: the API calls it matches fail with an error, answer late, or both. The error
is the service's own, in the service's own wire format (JSON, the query protocol's XML, S3's
XML, Lambda's REST), with the headers an SDK reads, so an SDK classifies and retries it as it
does the real one.

### In a Go test

```go
srv := stratustest.Start(t, stratustest.WithManifestFile("stratus.yaml"))

// The next two writes to the table fail with ProvisionedThroughputExceededException;
// the SDK's third attempt succeeds.
srv.InjectFault(stratustest.Fault{
    Service:  "dynamodb",
    Resource: "orders",
    Kind:     stratustest.FaultThrottling,
    Count:    2,
})
```

`InjectFault` returns the fault's id for `srv.RemoveFault(id)`; `srv.ClearFaults()` removes
all of them and `srv.Faults()` lists them, with how often each has applied (`Hits`). The
Testcontainers module has the same four, taking a context:

```go
fault, err := ctr.InjectFault(ctx, stratus.Fault{Service: "s3", Operation: "PutObject", Kind: stratus.FaultUnavailable})
// ...
err = ctr.RemoveFault(ctx, fault.ID)
```

### Over HTTP

From any language, and by hand, with the [control endpoint](../reference/endpoints.md):

```sh
# every SendMessage to the queue "jobs" fails with RequestThrottled, three times
curl -s -X POST localhost:4566/_stratus/faults \
  -d '{"service":"sqs","operation":"SendMessage","resource":"jobs","kind":"throttling","count":3}'
# {"id":"fault-1","service":"sqs","operation":"SendMessage","resource":"jobs","kind":"throttling","count":3,"hits":0}

curl -s localhost:4566/_stratus/faults                      # the faults, and their hits
curl -s -X DELETE localhost:4566/_stratus/faults/fault-1    # remove one
curl -s -X DELETE localhost:4566/_stratus/faults            # remove all
```

### In the manifest

A stack that should always misbehave a little declares its faults; they are there at start and
come back with a reset:

```yaml
faults:
  - service: dynamodb
    kind: throttling
    probability: 0.05          # one call in twenty
  - service: s3
    operation: GetObject
    delay: 300ms               # slow, not failing
```

### What a fault matches

| Field | Matches | Empty |
|---|---|---|
| `service` | the service, by its name in a credential scope: `sqs`, `sns`, `s3`, `dynamodb`, `dynamodbstreams`, `kinesis`, `lambda`, `states`, `events`, `scheduler`, `secretsmanager`, `ssm`, `iam`, `sts`. `stepfunctions`, `eventbridge` and the manifest's section names are understood too. `*` is every service | not allowed |
| `operation` | the API operation, as IAM names it, without the prefix: `PutItem`, `SendMessage`, `GetObject`, `Invoke`. Case does not matter | every operation |
| `resource` | a resource the call names: its ARN, a pattern of the ARN with `*`, or its name: a table's, a queue's, a bucket's, a function's. A table's name also matches its indexes, a bucket's its objects; `*` wildcards work on non-ARN names and paths too (`my-bucket/reports/*`, `orders/*`, `/app/*`, `db-*`, `job*`) | every call |
| `account` | the [account](accounts.md) the call acts in, 12 digits | every account |

Of several faults that match a call, the oldest applies. A call that names no resource, such as
`ListTables`, matches only faults without a `resource`.

### What a fault does

| Field | Effect |
|---|---|
| `kind: throttling` | the service's throttling error, below |
| `kind: internal-error` | the service's internal error, HTTP 500 |
| `kind: service-unavailable` | `ServiceUnavailable`, HTTP 503 |
| `code` | this error code instead, with HTTP 400 unless a kind or `status` says otherwise: any code of the service, such as `KMSThrottlingException` or `ResourceNotFoundException`. `kind: error` says the same and may be left out |
| `status`, `message` | the HTTP status (400 to 599) and the message, in place of the kind's |
| `delay` | the call waits this long first: `250ms`, `2s`. A fault with a delay and neither a kind nor a code only delays; the call then runs |
| `count` | the fault applies to this many calls and is then gone. Without it, it stays until it is removed |
| `probability` | the chance, above 0 and up to 1, that the fault applies to a call it matches. Without it, always |

A call a fault fails does nothing: no message is sent, no item written.

The errors of the three kinds are each service's own, from its API reference:

| Service | `throttling` | `internal-error` | `service-unavailable` |
|---|---|---|---|
| DynamoDB | `ProvisionedThroughputExceededException` 400 for the item operations, `ThrottlingException` 400 for the others and for DynamoDB Streams | `InternalServerError` 500 | `ServiceUnavailable` 503 |
| Kinesis | `ProvisionedThroughputExceededException` 400 for `PutRecord`, `PutRecords`, `GetRecords`, `GetShardIterator` and `SubscribeToShard`, `LimitExceededException` 400 for the others | `InternalFailureException` 500 | `ServiceUnavailable` 503 |
| S3 | `SlowDown` 503 | `InternalError` 500 | `ServiceUnavailable` 503 |
| SQS | `RequestThrottled` 400 | `InternalFailure` 500 | `ServiceUnavailable` 503 |
| SNS | `ThrottlingException` 400 | `InternalError` 500 | `ServiceUnavailable` 503 |
| Lambda | `TooManyRequestsException` 429 | `ServiceException` 500 | `ServiceUnavailable` 503 |
| Step Functions, STS | `ThrottlingException` 400 | `InternalFailure` 500 | `ServiceUnavailable` 503 |
| Secrets Manager | `ThrottlingException` 400 | `InternalServiceError` 500 | `ServiceUnavailable` 503 |
| SSM | `ThrottlingException` 400 | `InternalServerError` 500 | `ServiceUnavailable` 503 |
| EventBridge | `ThrottlingException` 400 | `InternalException` 500 | `ServiceUnavailable` 503 |
| EventBridge Scheduler | `ThrottlingException` 429 | `InternalServerException` 500 | `ServiceUnavailable` 503 |
| IAM | `ThrottlingException` 400 | `ServiceFailure` 500 | `ServiceUnavailable` 503 |

Where a service documents another throttling error for an operation, name it with `code`: SNS's
`Throttled` (with `status: 429`) for the SMS and subscription operations and its `KMSThrottling`
for `Publish`, Kinesis's `KMSThrottlingException`, DynamoDB's `RequestLimitExceeded`.

### What a fault never touches

- **The calls stratus makes itself.** An SNS topic delivering to a queue, an EventBridge rule
  starting an execution, a Lambda event source mapping polling a stream, a state machine's task
  calling DynamoDB, the web panel: none of them fails or waits. To test a failed delivery, make
  the target fail by its own means (a queue that does not exist, a function that returns an
  error).
- **The control endpoints** under `/_stratus/`, and function URLs.
- **A request IAM enforcement denies**: it is denied first.

### Retries

The AWS SDKs retry throttling errors and HTTP 500 and 503 answers. That is the point of most
tests with faults:

- to test that a call survives a blip, give the fault a `count` below the client's attempts and
  assert that the call succeeds and `Hits` is the count;
- to test what the application does when the retries run out, give no `count`, and remove the
  fault afterwards;
- to see the error itself, turn the client's retries off (`RetryMaxAttempts = 1` in the SDK for
  Go v2).

```go
func TestOrderIsStoredDespiteThrottling(t *testing.T) {
    srv := stratustest.Start(t, stratustest.WithManifestFile("stratus.yaml"))
    id := srv.InjectFault(stratustest.Fault{Service: "dynamodb", Operation: "PutItem", Kind: stratustest.FaultThrottling, Count: 2})

    if err := store.Save(ctx, order); err != nil { // the code under test, with its own client
        t.Fatalf("Save: %v", err)
    }
    if left := srv.Faults(); len(left) != 0 {
        t.Fatalf("fault %s was hit fewer than 2 times: %+v", id, left)
    }
}
```
