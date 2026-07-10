package lamvmgr

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/guregu/dynamo/v2"
)

// defaultDynamoDBEndpoint is the dynamodb-local endpoint newTestDynamoDB
// connects to when DYNAMODB_ENDPOINT is unset, matching docker-compose.yaml.
const defaultDynamoDBEndpoint = "http://localhost:8000"

// newTestDynamoDB returns a *dynamo.DB connected to dynamodb-local: the
// endpoint named by DYNAMODB_ENDPOINT, or defaultDynamoDBEndpoint if unset.
// Credentials are static dummy values — dynamodb-local doesn't validate
// them.
func newTestDynamoDB(tb testing.TB) *dynamo.DB {
	tb.Helper()
	endpoint := os.Getenv("DYNAMODB_ENDPOINT")
	if endpoint == "" {
		endpoint = defaultDynamoDBEndpoint
	}
	cfg := aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("dummy", "dummy", ""),
	}
	return dynamo.New(cfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})
}

// newTestTableName returns a table name unique to this call, so
// parallel tests sharing one dynamodb-local instance don't collide.
func newTestTableName(tb testing.TB) string {
	tb.Helper()
	return fmt.Sprintf("lamvmgr-test-%d", rand.Int64())
}

// newTestTableDB returns a *dynamo.DB connected to dynamodb-local (see
// newTestDynamoDB) and a table name unique to this call (see
// newTestTableName), registering tb.Cleanup to delete that table — if
// it was ever created — once the test finishes.
func newTestTableDB(tb testing.TB) (*dynamo.DB, string) {
	tb.Helper()
	db := newTestDynamoDB(tb)
	tableName := newTestTableName(tb)
	tb.Cleanup(func() {
		if err := db.Table(tableName).DeleteTable().Run(context.Background()); err != nil && !isResourceNotFoundErr(err) {
			tb.Errorf("delete test table %s: %v", tableName, err)
		}
	})
	return db, tableName
}
