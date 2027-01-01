module github.com/stratus-emulator/stratus

go 1.27.4

require (
	github.com/aws/aws-sdk-go-v2 v1.51.3
	github.com/aws/aws-sdk-go-v2/credentials v1.22.4
	github.com/aws/aws-sdk-go-v2/feature/s3/manager v1.23.43
	github.com/aws/aws-sdk-go-v2/service/dynamodb v1.76.4
	github.com/aws/aws-sdk-go-v2/service/dynamodbstreams v1.50.4
	github.com/aws/aws-sdk-go-v2/service/eventbridge v1.57.4
	github.com/aws/aws-sdk-go-v2/service/iam v1.72.4
	github.com/aws/aws-sdk-go-v2/service/kinesis v1.60.4
	github.com/aws/aws-sdk-go-v2/service/lambda v1.122.3
	github.com/aws/aws-sdk-go-v2/service/s3 v1.119.4
	github.com/aws/aws-sdk-go-v2/service/scheduler v1.29.4
	github.com/aws/aws-sdk-go-v2/service/secretsmanager v1.53.4
	github.com/aws/aws-sdk-go-v2/service/sfn v1.55.4
	github.com/aws/aws-sdk-go-v2/service/sns v1.50.4
	github.com/aws/aws-sdk-go-v2/service/sqs v1.55.4
	github.com/aws/aws-sdk-go-v2/service/ssm v1.86.4
	github.com/aws/aws-sdk-go-v2/service/sts v1.57.4
	github.com/aws/smithy-go v1.33.0
	github.com/recolabs/gnata v0.6.6
	go.yaml.in/yaml/v3 v3.0.6
)

require (
	github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream v1.8.3 // indirect
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.21 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.21 // indirect
	github.com/aws/aws-sdk-go-v2/internal/v4a v1.5.21 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.33 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/checksum v1.11.22 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/endpoint-discovery v1.13.21 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/presigned-url v1.14.21 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/s3shared v1.21.3 // indirect
	github.com/tidwall/gjson v1.18.0 // indirect
	github.com/tidwall/match v1.1.1 // indirect
	github.com/tidwall/pretty v1.2.1 // indirect
)
