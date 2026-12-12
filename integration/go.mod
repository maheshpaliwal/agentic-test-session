module github.com/maheshpaliwal/agentic-test-session/integration

go 1.26.0

require (
	github.com/jackc/pgx/v5 v5.9.2
	github.com/maheshpaliwal/agentic-test-session v0.0.0
	github.com/maheshpaliwal/agentic-test-session/collector v0.0.0
	github.com/maheshpaliwal/agentic-test-session/contrib/tqueue v0.0.0
	github.com/maheshpaliwal/agentic-test-session/contrib/tredis v0.0.0
	github.com/maheshpaliwal/agentic-test-session/contrib/tsql v0.0.0
	github.com/maheshpaliwal/agentic-test-session/proto v0.0.0
	github.com/redis/go-redis/v9 v9.23.0
)

require (
	github.com/aws/aws-sdk-go-v2 v1.47.3 // indirect
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.6 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.6 // indirect
	github.com/aws/aws-sdk-go-v2/service/sqs v1.52.4 // indirect
	github.com/aws/smithy-go v1.28.5 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	github.com/klauspost/compress v1.20.2 // indirect
	github.com/pierrec/lz4/v4 v4.1.15 // indirect
	github.com/rabbitmq/amqp091-go v1.15.0 // indirect
	github.com/segmentio/kafka-go v0.4.51 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/sync v0.21.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.39.0 // indirect
	google.golang.org/protobuf v1.36.9 // indirect
)

replace (
	github.com/maheshpaliwal/agentic-test-session => ../
	github.com/maheshpaliwal/agentic-test-session/collector => ../collector
	github.com/maheshpaliwal/agentic-test-session/contrib/tqueue => ../contrib/tqueue
	github.com/maheshpaliwal/agentic-test-session/contrib/tredis => ../contrib/tredis
	github.com/maheshpaliwal/agentic-test-session/contrib/tsql => ../contrib/tsql
	github.com/maheshpaliwal/agentic-test-session/proto => ../proto
)
