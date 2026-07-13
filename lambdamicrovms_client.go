package lamvmgr

//go:generate go run go.uber.org/mock/mockgen -source=lambdamicrovms_client.go -destination=lambdamicrovms_client_mock_test.go -package=lamvmgr

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/arn"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms"
)

// LambdaMicrovmClient is the subset of *lambdamicrovms.Client that lamvmgr
// uses. *lambdamicrovms.Client satisfies it unmodified; tests substitute a
// generated mock (see the go:generate directive above).
type LambdaMicrovmClient interface {
	GetMicrovmImage(ctx context.Context, params *lambdamicrovms.GetMicrovmImageInput, optFns ...func(*lambdamicrovms.Options)) (*lambdamicrovms.GetMicrovmImageOutput, error)
	ListMicrovmImages(ctx context.Context, params *lambdamicrovms.ListMicrovmImagesInput, optFns ...func(*lambdamicrovms.Options)) (*lambdamicrovms.ListMicrovmImagesOutput, error)
	RunMicrovm(ctx context.Context, params *lambdamicrovms.RunMicrovmInput, optFns ...func(*lambdamicrovms.Options)) (*lambdamicrovms.RunMicrovmOutput, error)
	GetMicrovm(ctx context.Context, params *lambdamicrovms.GetMicrovmInput, optFns ...func(*lambdamicrovms.Options)) (*lambdamicrovms.GetMicrovmOutput, error)
	CreateMicrovmAuthToken(ctx context.Context, params *lambdamicrovms.CreateMicrovmAuthTokenInput, optFns ...func(*lambdamicrovms.Options)) (*lambdamicrovms.CreateMicrovmAuthTokenOutput, error)
	SuspendMicrovm(ctx context.Context, params *lambdamicrovms.SuspendMicrovmInput, optFns ...func(*lambdamicrovms.Options)) (*lambdamicrovms.SuspendMicrovmOutput, error)
	TerminateMicrovm(ctx context.Context, params *lambdamicrovms.TerminateMicrovmInput, optFns ...func(*lambdamicrovms.Options)) (*lambdamicrovms.TerminateMicrovmOutput, error)
	ResumeMicrovm(ctx context.Context, params *lambdamicrovms.ResumeMicrovmInput, optFns ...func(*lambdamicrovms.Options)) (*lambdamicrovms.ResumeMicrovmOutput, error)
}

var _ LambdaMicrovmClient = (*lambdamicrovms.Client)(nil)

// ErrImageNotFound is returned by resolveMicrovmImage when no MicroVM image
// with the requested name exists.
var ErrImageNotFound = errors.New("microvm image not found")

// resolveMicrovmImage finds the MicroVM image named imageName and returns
// its ARN and tags. ListMicrovmImages' NameFilter matches substrings, so
// results are narrowed to an exact Name match here; pagination is followed
// to completion before deciding. Returns ErrImageNotFound if no image has
// that exact name, or an error if more than one does — image names are
// expected to be unique across images.
func resolveMicrovmImage(ctx context.Context, client LambdaMicrovmClient, imageName string) (imageArn string, tags map[string]string, err error) {
	var nextToken *string
	for {
		out, err := client.ListMicrovmImages(ctx, &lambdamicrovms.ListMicrovmImagesInput{
			NameFilter: aws.String(imageName),
			NextToken:  nextToken,
		})
		if err != nil {
			return "", nil, fmt.Errorf("list microvm images matching %q: %w", imageName, err)
		}

		for _, item := range out.Items {
			if aws.ToString(item.Name) != imageName {
				continue
			}
			if imageArn != "" {
				return "", nil, fmt.Errorf("multiple microvm images named %q", imageName)
			}
			imageArn = aws.ToString(item.ImageArn)
		}

		if out.NextToken == nil {
			break
		}
		nextToken = out.NextToken
	}

	if imageArn == "" {
		return "", nil, fmt.Errorf("%w: %q", ErrImageNotFound, imageName)
	}

	getOut, err := client.GetMicrovmImage(ctx, &lambdamicrovms.GetMicrovmImageInput{
		ImageIdentifier: aws.String(imageArn),
	})
	if err != nil {
		return "", nil, fmt.Errorf("get microvm image %s: %w", imageArn, err)
	}

	return imageArn, getOut.Tags, nil
}

// imageNameFromArn extracts the MicroVM image name from a MicroVM image ARN
// (arn:aws:lambda:<region>:<account-id>:microvm-image:<name> — see AWS's
// MicroVM images guide, docs.aws.amazon.com/lambda/latest/dg/microvms-images.html).
// Used by the reconcile loop, which only has an image's arn (the ledger's
// PK) and needs its name to build a probeTick. Uses aws-sdk-go-v2's arn
// package (already part of the core aws module, not a new dependency)
// rather than hand-rolled parsing: arn.Parse validates the "arn:" prefix
// and splits into 6 sections, leaving Resource as "microvm-image:<name>";
// the name is everything after that inner ':'.
func imageNameFromArn(imageArn string) (string, error) {
	a, err := arn.Parse(imageArn)
	if err != nil {
		return "", fmt.Errorf("parse microvm image arn %q: %w", imageArn, err)
	}
	_, name, ok := strings.Cut(a.Resource, ":")
	if !ok {
		return "", fmt.Errorf("malformed microvm image arn resource %q", a.Resource)
	}
	return name, nil
}
