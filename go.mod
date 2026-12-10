module github.com/stratus-emulator/stratus

go 1.27.4

require (
	github.com/aws/aws-sdk-go-v2 v1.49.0
	github.com/aws/aws-sdk-go-v2/feature/s3/manager v1.23.35
	github.com/aws/aws-sdk-go-v2/service/dynamodb v1.74.4
	github.com/aws/aws-sdk-go-v2/service/kinesis v1.58.3
	github.com/aws/aws-sdk-go-v2/service/s3 v1.117.1
	github.com/aws/aws-sdk-go-v2/service/sfn v1.53.3
	github.com/aws/aws-sdk-go-v2/service/sqs v1.53.3
	github.com/aws/smithy-go v1.28.13
	go.yaml.in/yaml/v3 v3.0.6
)

require (
	github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream v1.7.29 // indirect
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.15 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.15 // indirect
	github.com/aws/aws-sdk-go-v2/internal/v4a v1.5.15 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.27 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/checksum v1.11.16 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/endpoint-discovery v1.13.15 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/presigned-url v1.14.15 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/s3shared v1.20.15 // indirect
)
