package awsapi

import (
	"net/http"
	"strings"
)

// FaultKind names a failure a test asks the emulator to answer with. Each
// service renders a kind as its own error: throttling is DynamoDB's
// ProvisionedThroughputExceededException, S3's SlowDown, Lambda's
// TooManyRequestsException.
type FaultKind string

const (
	// FaultThrottling is the service refusing a request because too many
	// were made.
	FaultThrottling FaultKind = "throttling"
	// FaultInternalError is a failure inside the service, an HTTP 500.
	FaultInternalError FaultKind = "internal-error"
	// FaultUnavailable is the service being unavailable, an HTTP 503.
	FaultUnavailable FaultKind = "service-unavailable"
	// FaultError is an error the rule spells out itself: its code, HTTP
	// status and message.
	FaultError FaultKind = "error"
)

// Fault is the failure an injected fault answers one request with.
type Fault struct {
	Kind FaultKind
	// Code, Status and Message override what the service answers a fault of
	// the kind with; for FaultError they are the whole error.
	Code    string
	Status  int
	Message string
}

// FaultInjector decides whether a request fails although nothing is wrong
// with it. A service that has one asks it before it runs an operation; a
// service without one fails only by itself.
type FaultInjector interface {
	// Inject returns the fault to answer r with; nil runs the operation.
	// service is the service's name in a credential scope, operation the
	// API operation. resources lists the ARNs of what the request names;
	// it is called only when a rule asks about them. A delay a rule asks
	// for has passed when Inject returns.
	Inject(r *http.Request, service, operation string, resources func() []string) *Fault
}

// FaultErrors are the errors one service answers the fault kinds with.
type FaultErrors map[FaultKind]Error

// Error is f as the service whose errors are defaults answers it: the
// kind's error, with the code, status and message f names in place of the
// service's own. It is nil for a kind the service has no error for and f
// spells none out.
func (f *Fault) Error(defaults FaultErrors) *Error {
	e, ok := defaults[f.Kind]
	if !ok && f.Code == "" {
		return nil
	}
	if f.Code != "" && f.Code != e.Code {
		// Another error than the kind's: nothing of the kind's applies.
		e = Error{Code: f.Code, Status: e.Status}
		if !ok {
			e.Status = http.StatusBadRequest
		}
	}
	if f.Status != 0 {
		e.Status = f.Status
	}
	if f.Message != "" {
		e.Message = f.Message
	}
	if e.Message == "" {
		e.Message = "stratus: injected fault"
	}
	return &e
}

// Resources lists the ARNs the accesses of a request name, without "*".
func Resources(accesses []Access) []string {
	out := make([]string, 0, len(accesses))
	for _, a := range accesses {
		if a.Resource != "" && a.Resource != "*" {
			out = append(out, a.Resource)
		}
	}
	return out
}

// ResourceMatches reports whether the resource a fault rule names is arn:
// the ARN itself, its resource part (with or without its type prefix,
// such as "table/" or "function:"), a trailing "/"-prefixed path, or one
// segment of it, so that a table's name also names its indexes and a
// function's its versions. An S3 bucket's name names its objects too, and
// a non-ARN queue URL matches any "/"-separated suffix. Any form may use
// "*" as a wildcard for any run of characters, provided a wildcard pattern
// compared against a typed resource part includes "/" or ":" before "*".
func ResourceMatches(want, arn string) bool {
	if matchPattern(want, arn) {
		return true
	}
	if strings.HasPrefix(want, "arn:") {
		return false
	}
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) < 6 || parts[0] != "arn" {
		// Not an ARN: a queue URL, or a name.
		return matchSlashSuffix(want, arn, false)
	}
	rest := parts[5]
	if matchTypedRest(want, rest) {
		return true
	}
	if strings.HasPrefix(want, "/") && matchSlashSuffix(want, rest, true) {
		return true
	}
	switch parts[2] {
	case "s3":
		// An S3 object's ARN starts with its bucket.
		bucket, _, _ := strings.Cut(rest, "/")
		return matchPattern(want, bucket)
	case "secretsmanager":
		// A secret's ARN ends in "-" and six random characters.
		if i := len(rest) - 7; i > 0 && rest[i] == '-' {
			rest = rest[:i]
			if matchTypedRest(want, rest) {
				return true
			}
		}
	}
	// "table/orders/index/by-status" is orders, by-status, orders/index/by-status...
	for first := true; ; first = false {
		i := strings.IndexAny(rest, "/:")
		if i < 0 {
			return false
		}
		if !first && matchPattern(want, rest[:i]) {
			return true
		}
		if rest = rest[i+1:]; matchPattern(want, rest) {
			return true
		}
	}
}

func matchTypedRest(want, rest string) bool {
	if !strings.Contains(want, "*") {
		return want == rest
	}
	prefix, _, _ := strings.Cut(want, "*")
	if strings.ContainsAny(prefix, "/:") {
		return wildcard(want, rest)
	}
	return false
}

func matchSlashSuffix(want, s string, includeSlash bool) bool {
	for off := 0; ; {
		i := strings.IndexByte(s[off:], '/')
		if i < 0 {
			return false
		}
		idx := off + i
		if !includeSlash {
			idx++
		}
		if matchPattern(want, s[idx:]) {
			return true
		}
		off += i + 1
	}
}

func matchPattern(want, s string) bool {
	if strings.Contains(want, "*") {
		return wildcard(want, s)
	}
	return want == s
}

// wildcard reports whether s matches pattern, in which "*" stands for any
// run of characters.
func wildcard(pattern, s string) bool {
	parts := strings.Split(pattern, "*")
	if !strings.HasPrefix(s, parts[0]) {
		return false
	}
	s = s[len(parts[0]):]
	last := parts[len(parts)-1]
	for _, p := range parts[1 : len(parts)-1] {
		i := strings.Index(s, p)
		if i < 0 {
			return false
		}
		s = s[i+len(p):]
	}
	return len(parts) == 1 && s == "" || len(parts) > 1 && strings.HasSuffix(s, last)
}

// The errors every AWS service lists among its common errors, with the
// descriptions the API references give them.
var (
	CommonThrottling = Error{Status: http.StatusBadRequest, Code: "ThrottlingException",
		Message: "Your request rate is too high. The AWS SDKs automatically retry requests that receive this exception. " +
			"Reduce the frequency of requests."}
	CommonInternalFailure = Error{Status: http.StatusInternalServerError, Code: "InternalFailure",
		Message: "The request can't be processed right now because of an internal server issue. Try again later. " +
			"If the problem persists, contact AWS Support."}
	CommonUnavailable = Error{Status: http.StatusServiceUnavailable, Code: "ServiceUnavailable",
		Message: "The service is temporarily unavailable. Try again later."}
)

// InjectFault asks inj about a request and returns the error to answer it
// with, as the service whose errors are defaults has it; nil runs the
// operation.
func InjectFault(inj FaultInjector, r *http.Request, service, operation string, defaults FaultErrors, resources func() []string) *Error {
	f := inj.Inject(r, service, operation, resources)
	if f == nil {
		return nil
	}
	if e := f.Error(defaults); e != nil {
		return e
	}
	e := CommonInternalFailure
	return &e
}
