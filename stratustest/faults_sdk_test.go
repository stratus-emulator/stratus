package stratustest_test

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	kinesistypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedulertypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	smtypes "github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/stratus-emulator/stratus/stratustest"
)

const faultManifest = `
dynamodb:
  tables:
    - name: orders
      partitionKey: {name: id}
    - name: audit
      partitionKey: {name: id}
sqs:
  queues:
    - name: jobs
    - name: other
kinesis:
  streams:
    - name: clicks
s3:
  buckets:
    - name: files
    - name: logs
sns:
  topics:
    - name: alerts
      subscriptions:
        - queue: jobs
          rawMessageDelivery: true
secretsManager:
  secrets:
    - name: db/password
      value: hunter2
ssm:
  parameters:
    - name: /app/url
      value: https://example.com
`

// wantFault asserts err is the API error code, answered with the HTTP
// status.
func wantFault(t *testing.T, what string, err error, code string, status int) {
	t.Helper()
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("%s: %v, want %s", what, err, code)
	}
	var resp *smithyhttp.ResponseError
	if !errors.As(err, &resp) {
		t.Fatalf("%s: %v carries no HTTP response", what, err)
	}
	if apiErr.ErrorCode() != code || resp.HTTPStatusCode() != status {
		t.Fatalf("%s: %s (HTTP %d): %s; want %s (HTTP %d)", what, apiErr.ErrorCode(), resp.HTTPStatusCode(),
			apiErr.ErrorMessage(), code, status)
	}
}

func orderItem(id string) map[string]ddbtypes.AttributeValue {
	return map[string]ddbtypes.AttributeValue{"id": &ddbtypes.AttributeValueMemberS{Value: id}}
}

// A fault with a count fails that many calls, in DynamoDB's own error, and
// is gone; calls it does not match are untouched.
func TestFaultFailsTheNextCallsOfATable(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(faultManifest))
	ctx := t.Context()
	client := dynamodb.New(dynamodb.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL),
		Credentials: credentials(), RetryMaxAttempts: 1})
	put := func(table string) error {
		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table), Item: orderItem("1")})
		return err
	}

	id := srv.InjectFault(stratustest.Fault{
		Service: "dynamodb", Operation: "PutItem", Resource: "orders", Kind: stratustest.FaultThrottling, Count: 2,
	})
	if id == "" {
		t.Fatal("InjectFault returned no id")
	}

	if err := put("audit"); err != nil {
		t.Fatalf("PutItem on another table: %v", err)
	}
	if _, err := client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("orders"), Key: orderItem("1")}); err != nil {
		t.Fatalf("another operation on the table: %v", err)
	}
	for i := range 2 {
		err := put("orders")
		var throttled *ddbtypes.ProvisionedThroughputExceededException
		if !errors.As(err, &throttled) {
			t.Fatalf("PutItem %d: %v, want ProvisionedThroughputExceededException", i, err)
		}
		wantFault(t, "PutItem", err, "ProvisionedThroughputExceededException", http.StatusBadRequest)
		if !strings.Contains(throttled.ErrorMessage(), "provisioned throughput") {
			t.Errorf("message = %q", throttled.ErrorMessage())
		}
	}
	if faults := srv.Faults(); len(faults) != 0 {
		t.Errorf("faults after the count is used up: %+v", faults)
	}
	if err := put("orders"); err != nil {
		t.Fatalf("PutItem after the fault: %v", err)
	}
}

// An SDK retries a throttled call: a fault with a count below its attempts
// goes unnoticed by the application.
func TestFaultIsRetriedByTheSDK(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(faultManifest))
	client := dynamodb.New(dynamodb.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials()})
	srv.InjectFault(stratustest.Fault{Service: "dynamodb", Kind: stratustest.FaultInternalError, Count: 1})
	srv.InjectFault(stratustest.Fault{Service: "dynamodb", Kind: stratustest.FaultThrottling, Count: 1})

	if _, err := client.PutItem(t.Context(), &dynamodb.PutItemInput{TableName: aws.String("orders"), Item: orderItem("1")}); err != nil {
		t.Fatalf("PutItem: %v", err)
	}
	if faults := srv.Faults(); len(faults) != 0 {
		t.Errorf("faults left: %+v", faults)
	}
}

// Each service answers a fault kind with its own error, in its own
// protocol: the SDK's typed error, where it has one, proves the wire shape.
func TestFaultsInEveryProtocol(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(faultManifest))
	ctx := t.Context()
	creds := credentials()
	endpoint := aws.String(srv.URL)
	// fail injects one fault of the kind for the service and returns it to
	// the caller to provoke.
	fail := func(service, kind string) {
		t.Helper()
		srv.InjectFault(stratustest.Fault{Service: service, Kind: kind, Count: 1})
	}

	t.Run("awsJson1.0 DynamoDB", func(t *testing.T) {
		client := dynamodb.New(dynamodb.Options{Region: stratustest.Region, BaseEndpoint: endpoint, Credentials: creds, RetryMaxAttempts: 1})
		fail("dynamodb", stratustest.FaultInternalError)
		_, err := client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("orders")})
		var internal *ddbtypes.InternalServerError
		if !errors.As(err, &internal) {
			t.Fatalf("Scan: %v, want InternalServerError", err)
		}
		wantFault(t, "Scan", err, "InternalServerError", http.StatusInternalServerError)

		fail("dynamodb", stratustest.FaultUnavailable)
		_, err = client.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("orders")})
		wantFault(t, "Scan", err, "ServiceUnavailable", http.StatusServiceUnavailable)

		// Managing tables is throttled with ThrottlingException.
		fail("dynamodb", stratustest.FaultThrottling)
		_, err = client.ListTables(ctx, &dynamodb.ListTablesInput{})
		wantFault(t, "ListTables", err, "ThrottlingException", http.StatusBadRequest)
	})

	t.Run("awsJson1.0 SQS", func(t *testing.T) {
		client := sqs.New(sqs.Options{Region: stratustest.Region, BaseEndpoint: endpoint, Credentials: creds, RetryMaxAttempts: 1})
		url := queueURL(t, client, "jobs")
		fail("sqs", stratustest.FaultThrottling)
		_, err := client.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: url, MessageBody: aws.String("m")})
		var throttled *sqstypes.RequestThrottled
		if !errors.As(err, &throttled) {
			t.Fatalf("SendMessage: %v, want RequestThrottled", err)
		}
		wantFault(t, "SendMessage", err, "RequestThrottled", http.StatusBadRequest)
		fail("sqs", stratustest.FaultUnavailable)
		_, err = client.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: url, MessageBody: aws.String("m")})
		wantFault(t, "SendMessage", err, "ServiceUnavailable", http.StatusServiceUnavailable)
	})

	t.Run("awsQuery SQS", func(t *testing.T) {
		fail("sqs", stratustest.FaultThrottling)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/000000000000/jobs",
			strings.NewReader("Action=SendMessage&MessageBody=m&Version=2012-11-05"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20260101/eu-central-1/sqs/aws4_request, SignedHeaders=host, Signature=0")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "<Code>RequestThrottled</Code>") ||
			!strings.Contains(string(body), "<Type>Sender</Type>") {
			t.Fatalf("query SendMessage: HTTP %d %s, want RequestThrottled", resp.StatusCode, body)
		}
	})

	t.Run("awsJson1.1 Kinesis", func(t *testing.T) {
		client := kinesis.New(kinesis.Options{Region: stratustest.Region, BaseEndpoint: endpoint, Credentials: creds, RetryMaxAttempts: 1})
		fail("kinesis", stratustest.FaultThrottling)
		_, err := client.PutRecord(ctx, &kinesis.PutRecordInput{StreamName: aws.String("clicks"), PartitionKey: aws.String("k"), Data: []byte("d")})
		var throttled *kinesistypes.ProvisionedThroughputExceededException
		if !errors.As(err, &throttled) {
			t.Fatalf("PutRecord: %v, want ProvisionedThroughputExceededException", err)
		}
		// Managing streams is throttled with LimitExceededException.
		fail("kinesis", stratustest.FaultThrottling)
		_, err = client.ListStreams(ctx, &kinesis.ListStreamsInput{})
		var limit *kinesistypes.LimitExceededException
		if !errors.As(err, &limit) {
			t.Fatalf("ListStreams: %v, want LimitExceededException", err)
		}
		fail("kinesis", stratustest.FaultInternalError)
		_, err = client.ListStreams(ctx, &kinesis.ListStreamsInput{})
		var internal *kinesistypes.InternalFailureException
		if !errors.As(err, &internal) {
			t.Fatalf("ListStreams: %v, want InternalFailureException", err)
		}
		wantFault(t, "ListStreams", err, "InternalFailureException", http.StatusInternalServerError)
	})

	t.Run("awsJson1.1 Secrets Manager, Systems Manager, EventBridge, Step Functions", func(t *testing.T) {
		secrets := secretsmanager.New(secretsmanager.Options{Region: stratustest.Region, BaseEndpoint: endpoint, Credentials: creds, RetryMaxAttempts: 1})
		fail("secretsmanager", stratustest.FaultInternalError)
		_, err := secrets.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: aws.String("db/password")})
		var internal *smtypes.InternalServiceError
		if !errors.As(err, &internal) {
			t.Fatalf("GetSecretValue: %v, want InternalServiceError", err)
		}
		fail("secretsmanager", stratustest.FaultThrottling)
		_, err = secrets.GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: aws.String("db/password")})
		wantFault(t, "GetSecretValue", err, "ThrottlingException", http.StatusBadRequest)

		params := ssm.New(ssm.Options{Region: stratustest.Region, BaseEndpoint: endpoint, Credentials: creds, RetryMaxAttempts: 1})
		fail("ssm", stratustest.FaultInternalError)
		_, err = params.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String("/app/url")})
		var ssmInternal *ssmtypes.InternalServerError
		if !errors.As(err, &ssmInternal) {
			t.Fatalf("GetParameter: %v, want InternalServerError", err)
		}
		fail("ssm", stratustest.FaultThrottling)
		_, err = params.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String("/app/url")})
		wantFault(t, "GetParameter", err, "ThrottlingException", http.StatusBadRequest)

		bus := eventbridge.New(eventbridge.Options{Region: stratustest.Region, BaseEndpoint: endpoint, Credentials: creds, RetryMaxAttempts: 1})
		fail("eventbridge", stratustest.FaultInternalError)
		_, err = bus.ListRules(ctx, &eventbridge.ListRulesInput{})
		wantFault(t, "ListRules", err, "InternalException", http.StatusInternalServerError)

		machines := sfn.New(sfn.Options{Region: stratustest.Region, BaseEndpoint: endpoint, Credentials: creds, RetryMaxAttempts: 1})
		fail("stepfunctions", stratustest.FaultThrottling)
		_, err = machines.ListStateMachines(ctx, &sfn.ListStateMachinesInput{})
		wantFault(t, "ListStateMachines", err, "ThrottlingException", http.StatusBadRequest)
	})

	t.Run("awsQuery SNS, IAM, STS", func(t *testing.T) {
		topics := sns.New(sns.Options{Region: stratustest.Region, BaseEndpoint: endpoint, Credentials: creds, RetryMaxAttempts: 1})
		fail("sns", stratustest.FaultThrottling)
		_, err := topics.ListTopics(ctx, &sns.ListTopicsInput{})
		wantFault(t, "ListTopics", err, "ThrottlingException", http.StatusBadRequest)
		fail("sns", stratustest.FaultInternalError)
		_, err = topics.ListTopics(ctx, &sns.ListTopicsInput{})
		wantFault(t, "ListTopics", err, "InternalError", http.StatusInternalServerError)

		users := iam.New(iam.Options{Region: "us-east-1", BaseEndpoint: endpoint, Credentials: creds, RetryMaxAttempts: 1})
		fail("iam", stratustest.FaultInternalError)
		_, err = users.ListUsers(ctx, &iam.ListUsersInput{})
		var failure *iamtypes.ServiceFailureException
		if !errors.As(err, &failure) {
			t.Fatalf("ListUsers: %v, want ServiceFailure", err)
		}
		wantFault(t, "ListUsers", err, "ServiceFailure", http.StatusInternalServerError)

		tokens := sts.New(sts.Options{Region: stratustest.Region, BaseEndpoint: endpoint, Credentials: creds, RetryMaxAttempts: 1})
		fail("sts", stratustest.FaultThrottling)
		_, err = tokens.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
		wantFault(t, "GetCallerIdentity", err, "ThrottlingException", http.StatusBadRequest)
	})

	t.Run("restXml S3", func(t *testing.T) {
		client := s3.New(s3.Options{Region: stratustest.Region, BaseEndpoint: endpoint, UsePathStyle: true, Credentials: creds, RetryMaxAttempts: 1})
		put := func(bucket string) error {
			_, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("a/b.txt"), Body: strings.NewReader("x")})
			return err
		}
		srv.InjectFault(stratustest.Fault{Service: "s3", Resource: "files", Kind: stratustest.FaultThrottling, Count: 1})
		if err := put("logs"); err != nil {
			t.Fatalf("PutObject in another bucket: %v", err)
		}
		wantFault(t, "PutObject", put("files"), "SlowDown", http.StatusServiceUnavailable)
		if err := put("files"); err != nil {
			t.Fatalf("PutObject after the fault: %v", err)
		}
		fail("s3", stratustest.FaultInternalError)
		_, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("files"), Key: aws.String("a/b.txt")})
		wantFault(t, "GetObject", err, "InternalError", http.StatusInternalServerError)
	})

	t.Run("restJson1 Lambda and Scheduler", func(t *testing.T) {
		functions := lambda.New(lambda.Options{Region: stratustest.Region, BaseEndpoint: endpoint, Credentials: creds, RetryMaxAttempts: 1})
		fail("lambda", stratustest.FaultThrottling)
		_, err := functions.ListFunctions(ctx, &lambda.ListFunctionsInput{})
		var throttled *lambdatypes.TooManyRequestsException
		if !errors.As(err, &throttled) {
			t.Fatalf("ListFunctions: %v, want TooManyRequestsException", err)
		}
		wantFault(t, "ListFunctions", err, "TooManyRequestsException", http.StatusTooManyRequests)
		fail("lambda", stratustest.FaultInternalError)
		_, err = functions.ListFunctions(ctx, &lambda.ListFunctionsInput{})
		var internal *lambdatypes.ServiceException
		if !errors.As(err, &internal) {
			t.Fatalf("ListFunctions: %v, want ServiceException", err)
		}

		schedules := scheduler.New(scheduler.Options{Region: stratustest.Region, BaseEndpoint: endpoint, Credentials: creds, RetryMaxAttempts: 1})
		fail("scheduler", stratustest.FaultThrottling)
		_, err = schedules.ListSchedules(ctx, &scheduler.ListSchedulesInput{})
		var limited *schedulertypes.ThrottlingException
		if !errors.As(err, &limited) {
			t.Fatalf("ListSchedules: %v, want ThrottlingException", err)
		}
		wantFault(t, "ListSchedules", err, "ThrottlingException", http.StatusTooManyRequests)
		fail("scheduler", stratustest.FaultInternalError)
		_, err = schedules.ListSchedules(ctx, &scheduler.ListSchedulesInput{})
		var schedulerInternal *schedulertypes.InternalServerException
		if !errors.As(err, &schedulerInternal) {
			t.Fatalf("ListSchedules: %v, want InternalServerException", err)
		}
	})

	if faults := srv.Faults(); len(faults) != 0 {
		t.Errorf("faults left: %+v", faults)
	}
}

// A fault spells out any error, matches one account, and may only delay.
func TestFaultWithItsOwnErrorAccountAndDelay(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(faultManifest))
	ctx := t.Context()
	clientOf := func(creds aws.CredentialsProvider) *dynamodb.Client {
		return dynamodb.New(dynamodb.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: creds, RetryMaxAttempts: 1})
	}
	list := func(c *dynamodb.Client) error {
		_, err := c.ListTables(ctx, &dynamodb.ListTablesInput{})
		return err
	}
	const other = "222222222222"

	srv.InjectFault(stratustest.Fault{
		Service: "dynamodb", Account: other, Code: "RequestLimitExceeded", Status: 400, Message: "too much, account-wide",
	})
	if err := list(clientOf(credentials())); err != nil {
		t.Fatalf("the default account: %v", err)
	}
	err := list(clientOf(stratustest.Credentials(other)))
	var limit *ddbtypes.RequestLimitExceeded
	if !errors.As(err, &limit) || limit.ErrorMessage() != "too much, account-wide" {
		t.Fatalf("account %s: %v, want RequestLimitExceeded", other, err)
	}
	// Without a count the fault stays, and counts what it failed.
	if faults := srv.Faults(); len(faults) != 1 || faults[0].Hits != 1 || faults[0].Kind != stratustest.FaultError {
		t.Fatalf("faults = %+v", faults)
	}
	srv.ClearFaults()
	if err := list(clientOf(stratustest.Credentials(other))); err != nil {
		t.Fatalf("after ClearFaults: %v", err)
	}

	// A delay alone answers late, and well.
	id := srv.InjectFault(stratustest.Fault{Service: "*", Delay: 150 * time.Millisecond})
	start := time.Now()
	if err := list(clientOf(credentials())); err != nil {
		t.Fatalf("a delayed call: %v", err)
	}
	if took := time.Since(start); took < 150*time.Millisecond {
		t.Errorf("the delayed call took %v, want at least 150ms", took)
	}
	if !srv.RemoveFault(id) || srv.RemoveFault(id) {
		t.Error("RemoveFault: want true once, then false")
	}
}

// The emulator's own calls never fail: SNS still delivers to a queue whose
// service is failing for clients.
func TestFaultsSpareTheEmulatorsOwnCalls(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(faultManifest))
	ctx := t.Context()
	queues := sqs.New(sqs.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials(), RetryMaxAttempts: 1})
	topics := newSNSClient(srv)
	url := queueURL(t, queues, "jobs")

	srv.InjectFault(stratustest.Fault{Service: "sqs", Kind: stratustest.FaultUnavailable})
	if _, err := topics.Publish(ctx, &sns.PublishInput{
		TopicArn: aws.String("arn:aws:sns:" + stratustest.Region + ":" + stratustest.Account + ":alerts"), Message: aws.String("hello"),
	}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	_, err := queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: url})
	wantFault(t, "ReceiveMessage", err, "ServiceUnavailable", http.StatusServiceUnavailable)

	srv.ClearFaults()
	out, err := queues.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: url})
	if err != nil || len(out.Messages) != 1 {
		t.Fatalf("ReceiveMessage after the fault: %d messages, %v; want the one SNS delivered", len(out.Messages), err)
	}
}

// The control endpoint adds, lists and removes faults; the manifest's come
// back with a reset.
func TestFaultsEndpointAndManifest(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(faultManifest+`
faults:
  - service: s3
    operation: GetObject
    resource: files
    kind: throttling
    delay: 5ms
`))
	ctx := t.Context()
	client := s3.New(s3.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), UsePathStyle: true, Credentials: credentials(), RetryMaxAttempts: 1})
	get := func() error {
		_, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("files"), Key: aws.String("k")})
		return err
	}
	wantFault(t, "GetObject", get(), "SlowDown", http.StatusServiceUnavailable)

	type rule struct {
		ID, Service, Operation, Resource, Kind, Code, Delay string
		Status, Count, Hits                                 int
	}
	list := func() []rule {
		t.Helper()
		status, body := getBody(t, srv.URL+"/_stratus/faults")
		var out struct{ Faults []rule }
		if err := json.Unmarshal([]byte(body), &out); err != nil || status != http.StatusOK {
			t.Fatalf("GET /_stratus/faults = %d %s: %v", status, body, err)
		}
		return out.Faults
	}
	rules := list()
	if len(rules) != 1 || rules[0].Service != "s3" || rules[0].Resource != "files" || rules[0].Hits != 1 || rules[0].Delay != "5ms" {
		t.Fatalf("faults = %+v", rules)
	}

	resp := do(t, http.MethodPost, srv.URL+"/_stratus/faults",
		`{"service": "s3", "operation": "ListBuckets", "code": "RequestTimeout", "status": 400, "message": "slow", "count": 1}`, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /_stratus/faults = %d, want 201", resp.StatusCode)
	}
	if rules = list(); len(rules) != 2 || rules[1].Kind != "error" || rules[1].Code != "RequestTimeout" || rules[1].ID == "" {
		t.Fatalf("faults = %+v", rules)
	}
	_, err := client.ListBuckets(ctx, &s3.ListBucketsInput{})
	wantFault(t, "ListBuckets", err, "RequestTimeout", http.StatusBadRequest)
	if _, err := client.ListBuckets(ctx, &s3.ListBucketsInput{}); err != nil {
		t.Fatalf("ListBuckets after its fault: %v", err)
	}

	for _, bad := range []string{
		`{"kind": "throttling"}`,
		`{"service": "nosuch", "kind": "throttling"}`,
		`{"service": "s3", "kind": "sometimes"}`,
		`{"service": "s3"}`,
		`{"service": "s3", "kind": "error"}`,
		`{"service": "s3", "kind": "throttling", "probability": 2}`,
		`{"service": "s3", "kind": "throttling", "status": 200}`,
		`{"service": "s3", "kind": "throttling", "delay": 5}`,
		`not json`,
	} {
		if resp := do(t, http.MethodPost, srv.URL+"/_stratus/faults", bad, nil); resp.StatusCode != http.StatusBadRequest {
			t.Errorf("POST %s = %d, want 400", bad, resp.StatusCode)
		}
	}

	// One fault goes by its id, all of them at once.
	if resp := do(t, http.MethodDelete, srv.URL+"/_stratus/faults/"+rules[0].ID, "", nil); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE the fault = %d, want 204", resp.StatusCode)
	}
	if resp := do(t, http.MethodDelete, srv.URL+"/_stratus/faults/"+rules[0].ID, "", nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("DELETE the fault again = %d, want 404", resp.StatusCode)
	}
	if err := get(); apiCode(err) != "NoSuchKey" {
		t.Fatalf("GetObject without the fault: %v, want NoSuchKey", err)
	}
	srv.InjectFault(stratustest.Fault{Service: "s3", Kind: stratustest.FaultInternalError})
	if resp := do(t, http.MethodDelete, srv.URL+"/_stratus/faults", "", nil); resp.StatusCode != http.StatusNoContent || len(srv.Faults()) != 0 {
		t.Fatalf("DELETE /_stratus/faults = %d, %d faults left", resp.StatusCode, len(srv.Faults()))
	}

	// A reset starts over with the manifest's faults.
	srv.Reset()
	if rules = list(); len(rules) != 1 || rules[0].Operation != "GetObject" || rules[0].Hits != 0 {
		t.Fatalf("faults after a reset = %+v", rules)
	}
	wantFault(t, "GetObject", get(), "SlowDown", http.StatusServiceUnavailable)
}

func getBody(t *testing.T, url string) (int, string) {
	t.Helper()
	return get(t, http.DefaultClient, url)
}

func TestFaultResourceWildcardPatterns(t *testing.T) {
	srv := stratustest.Start(t, stratustest.WithManifest(faultManifest))
	ctx := t.Context()

	s3Client := s3.New(s3.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), UsePathStyle: true, Credentials: credentials(), RetryMaxAttempts: 1})
	srv.InjectFault(stratustest.Fault{Service: "s3", Resource: "files/reports/*", Kind: stratustest.FaultThrottling})

	_, err := s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String("files"),
		Key:    aws.String("reports/q1.csv"),
		Body:   strings.NewReader("ok"),
	})
	wantFault(t, "PutObject matching prefix", err, "SlowDown", http.StatusServiceUnavailable)

	if _, err := s3Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String("files"),
		Key:    aws.String("other/q1.csv"),
		Body:   strings.NewReader("ok"),
	}); err != nil {
		t.Fatalf("PutObject outside prefix: %v", err)
	}

	ssmClient := ssm.New(ssm.Options{Region: stratustest.Region, BaseEndpoint: aws.String(srv.URL), Credentials: credentials(), RetryMaxAttempts: 1})
	srv.InjectFault(stratustest.Fault{Service: "ssm", Resource: "/app/*", Kind: stratustest.FaultThrottling})
	_, err = ssmClient.GetParameter(ctx, &ssm.GetParameterInput{Name: aws.String("/app/url")})
	wantFault(t, "GetParameter matching /app/*", err, "ThrottlingException", http.StatusBadRequest)
}
