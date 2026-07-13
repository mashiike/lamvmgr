package lamvmgr

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms/types"
	"go.uber.org/mock/gomock"
)

func TestResolveMicrovmImage(t *testing.T) {
	t.Parallel()

	t.Run("resolves an exact name match", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api-v2"), ImageArn: aws.String("arn:api-v2")},
				{Name: aws.String("api"), ImageArn: aws.String("arn:api")},
			},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), &lambdamicrovms.GetMicrovmImageInput{ImageIdentifier: aws.String("arn:api")}).Return(&lambdamicrovms.GetMicrovmImageOutput{
			Tags: map[string]string{"k": "v"},
		}, nil)

		arn, tags, err := resolveMicrovmImage(context.Background(), client, "api")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if arn != "arn:api" {
			t.Errorf("arn = %q, want %q", arn, "arn:api")
		}
		if tags["k"] != "v" {
			t.Errorf("tags = %v", tags)
		}
	})

	t.Run("returns ErrImageNotFound when only a substring match exists", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api-v2"), ImageArn: aws.String("arn:api-v2")},
			},
		}, nil)

		_, _, err := resolveMicrovmImage(context.Background(), client, "api")
		if !errors.Is(err, ErrImageNotFound) {
			t.Fatalf("error = %v, want ErrImageNotFound", err)
		}
	})

	t.Run("errors when multiple images share the same name", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{
				{Name: aws.String("api"), ImageArn: aws.String("arn:1")},
				{Name: aws.String("api"), ImageArn: aws.String("arn:2")},
			},
		}, nil)

		_, _, err := resolveMicrovmImage(context.Background(), client, "api")
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("follows pagination to the end", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		gomock.InOrder(
			client.EXPECT().ListMicrovmImages(gomock.Any(), &lambdamicrovms.ListMicrovmImagesInput{
				NameFilter: aws.String("api"),
			}).Return(&lambdamicrovms.ListMicrovmImagesOutput{
				Items:     []types.MicrovmImageSummary{{Name: aws.String("api-v2"), ImageArn: aws.String("arn:api-v2")}},
				NextToken: aws.String("page2"),
			}, nil),
			client.EXPECT().ListMicrovmImages(gomock.Any(), &lambdamicrovms.ListMicrovmImagesInput{
				NameFilter: aws.String("api"),
				NextToken:  aws.String("page2"),
			}).Return(&lambdamicrovms.ListMicrovmImagesOutput{
				Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
			}, nil),
		)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.GetMicrovmImageOutput{Tags: map[string]string{}}, nil)

		arn, _, err := resolveMicrovmImage(context.Background(), client, "api")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if arn != "arn:api" {
			t.Errorf("arn = %q, want %q", arn, "arn:api")
		}
	})

	t.Run("propagates a ListMicrovmImages error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(nil, errors.New("boom"))

		_, _, err := resolveMicrovmImage(context.Background(), client, "api")
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("propagates a GetMicrovmImage error", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		client := NewMockLambdaMicrovmClient(ctrl)
		client.EXPECT().ListMicrovmImages(gomock.Any(), gomock.Any()).Return(&lambdamicrovms.ListMicrovmImagesOutput{
			Items: []types.MicrovmImageSummary{{Name: aws.String("api"), ImageArn: aws.String("arn:api")}},
		}, nil)
		client.EXPECT().GetMicrovmImage(gomock.Any(), gomock.Any()).Return(nil, errors.New("boom"))

		_, _, err := resolveMicrovmImage(context.Background(), client, "api")
		if err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}

func TestImageNameFromArn(t *testing.T) {
	t.Parallel()

	t.Run("extracts the name after microvm-image:", func(t *testing.T) {
		t.Parallel()
		name, err := imageNameFromArn("arn:aws:lambda:us-east-1:123456789012:microvm-image:my-microvm-image")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if name != "my-microvm-image" {
			t.Errorf("name = %q, want %q", name, "my-microvm-image")
		}
	})

	t.Run("AWS-managed base image arn (owner segment is \"aws\", not an account id)", func(t *testing.T) {
		t.Parallel()
		name, err := imageNameFromArn("arn:aws:lambda:us-east-1:aws:microvm-image:al2023-1")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if name != "al2023-1" {
			t.Errorf("name = %q, want %q", name, "al2023-1")
		}
	})

	t.Run("not an arn at all", func(t *testing.T) {
		t.Parallel()
		if _, err := imageNameFromArn("not-an-arn"); err == nil {
			t.Fatal("expected error, got nil")
		}
	})

	t.Run("arn with no resource-type:name separator", func(t *testing.T) {
		t.Parallel()
		if _, err := imageNameFromArn("arn:aws:lambda:us-east-1:123456789012:microvm-image-without-a-name"); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}
