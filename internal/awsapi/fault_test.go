package awsapi

import (
	"net/http"
	"testing"
)

func TestResourceMatches(t *testing.T) {
	for _, tc := range []struct {
		want, arn string
		match     bool
	}{
		{"arn:aws:dynamodb:eu-central-1:000000000000:table/orders", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", true},
		{"orders", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", true},
		{"table/orders", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", true},
		{"orders", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders/index/by-status", true},
		{"by-status", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders/index/by-status", true},
		{"order", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", false},
		{"table", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", false},
		{"arn:aws:dynamodb:*:table/ord*", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", true},
		{"arn:aws:dynamodb:*:table/x*", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", false},
		{"*", "anything", true},
		{"jobs", "arn:aws:sqs:eu-central-1:000000000000:jobs", true},
		{"files", "arn:aws:s3:::files", true},
		{"files", "arn:aws:s3:::files/a/b.txt", true},
		{"a", "arn:aws:s3:::files/a/b.txt", false},
		{"files/a/b.txt", "arn:aws:s3:::files/a/b.txt", true},
		{"resize", "arn:aws:lambda:eu-central-1:000000000000:function:resize:3", true},
		{"/app/db/url", "arn:aws:ssm:eu-central-1:000000000000:parameter/app/db/url", true},
		{"/db/url", "arn:aws:ssm:eu-central-1:000000000000:parameter/app/db/url", true},
		{"/app/*", "arn:aws:ssm:eu-central-1:000000000000:parameter/app/db/url", true},
		{"/db/*", "arn:aws:ssm:eu-central-1:000000000000:parameter/app/db/url", true},
		{"/other/*", "arn:aws:ssm:eu-central-1:000000000000:parameter/app/db/url", false},
		{"db-password", "arn:aws:secretsmanager:eu-central-1:000000000000:secret:db-password-AbCdEf", true},
		{"db-*", "arn:aws:secretsmanager:eu-central-1:000000000000:secret:db-password-AbCdEf", true},
		{"secret:db-*", "arn:aws:secretsmanager:eu-central-1:000000000000:secret:db-password-AbCdEf", true},
		{"s*", "arn:aws:secretsmanager:eu-central-1:000000000000:secret:db-password-AbCdEf", false},
		{"f*", "arn:aws:lambda:eu-central-1:000000000000:function:resize:3", false},
		{"my-bucket/reports/*", "arn:aws:s3:::my-bucket/reports/q1.csv", true},
		{"my-bucket/reports/*", "arn:aws:s3:::my-bucket/other/q1.csv", false},
		{"my-bucket/reports/*", "arn:aws:s3:::my-bucket", false},
		{"fil*", "arn:aws:s3:::files/a/b.txt", true},
		{"b*", "arn:aws:s3:::files/b/c.txt", false},
		{"reports/*", "arn:aws:s3:::files/reports/q1.csv", false},
		{"ord*", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", true},
		{"t*", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", false},
		{"orders/*", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders/index/by-status", true},
		{"table/*", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", true},
		{"audit*", "arn:aws:dynamodb:eu-central-1:000000000000:table/orders", false},
		{"job*", "https://sqs.eu-central-1.amazonaws.com/000000000000/jobs", true},
		{"000000000000/jobs", "https://sqs.eu-central-1.amazonaws.com/000000000000/jobs", true},
		{"000000000000/job*", "https://sqs.eu-central-1.amazonaws.com/000000000000/jobs", true},
		{"other*", "https://sqs.eu-central-1.amazonaws.com/000000000000/jobs", false},
		{"arn:aws:sqs:eu-central-1:000000000000:other", "arn:aws:sqs:eu-central-1:000000000000:jobs", false},
	} {
		if got := ResourceMatches(tc.want, tc.arn); got != tc.match {
			t.Errorf("ResourceMatches(%q, %q) = %v, want %v", tc.want, tc.arn, got, tc.match)
		}
	}
}

func TestFaultError(t *testing.T) {
	defaults := FaultErrors{
		FaultThrottling: {Status: 429, Code: "TooManyRequestsException", Message: "slow down"},
	}
	for _, tc := range []struct {
		fault Fault
		want  *Error
	}{
		{Fault{Kind: FaultThrottling}, &Error{Status: 429, Code: "TooManyRequestsException", Message: "slow down"}},
		{Fault{Kind: FaultThrottling, Message: "m"}, &Error{Status: 429, Code: "TooManyRequestsException", Message: "m"}},
		{Fault{Kind: FaultThrottling, Code: "Other"}, &Error{Status: 429, Code: "Other", Message: "stratus: injected fault"}},
		{Fault{Kind: FaultError, Code: "Custom", Status: http.StatusConflict, Message: "m"}, &Error{Status: 409, Code: "Custom", Message: "m"}},
		{Fault{Kind: FaultError, Code: "Custom"}, &Error{Status: 400, Code: "Custom", Message: "stratus: injected fault"}},
		{Fault{Kind: FaultInternalError}, nil},
	} {
		got := tc.fault.Error(defaults)
		if (got == nil) != (tc.want == nil) || got != nil && *got != *tc.want {
			t.Errorf("%+v: got %+v, want %+v", tc.fault, got, tc.want)
		}
	}
}
