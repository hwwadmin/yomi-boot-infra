// Package oss 基于 aws-sdk-go-v2 的 Storage 实现。
//
// @author zwei
package oss

import (
	"context"
	"io"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"

	storage "github.com/hwwadmin/yomi-boot-infra/oss/contract"
	"github.com/hwwadmin/yomi-boot/appctx"
	"github.com/hwwadmin/yomi-boot/errs"
)

var _ storage.Storage = (*s3Storage)(nil)

// s3Storage 是基于 AWS S3 的 Storage 实现
type s3Storage struct {
	name             string
	client           *s3.Client
	presigner        *s3.PresignClient
	publicBaseURL    string
	maxPresignExpiry time.Duration
	httpEndpoint     bool
}

// newS3Client 复用 S3 兼容服务的请求与错误映射。
func newS3Client(cfg Config, backend S3Config, name string) (storage.Storage, error) {
	region := strings.TrimSpace(backend.Region)
	endpoint := strings.TrimSpace(backend.Endpoint)

	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background(),
		awsconfig.WithRegion(region),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			backend.AccessKeyID,
			backend.SecretAccessKey,
			"",
		)),
	)
	if err != nil {
		return nil, errs.Wrap(err, "oss: 加载 %s 配置失败", name)
	}

	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = backend.UsePathStyle
		}
	})

	return &s3Storage{
		name:             name,
		client:           client,
		presigner:        s3.NewPresignClient(client),
		publicBaseURL:    strings.TrimSpace(cfg.PublicBaseURL),
		maxPresignExpiry: cfg.maxPresignExpiryOrDefault(),
		httpEndpoint:     isHTTPEndpoint(endpoint),
	}, nil
}

// PutObject 上传对象，成功返回可入库的逻辑 URI
func (s *s3Storage) PutObject(ctx context.Context, bucket, key string, body io.Reader, size int64, opts ...storage.PutOption) (string, error) {
	ctx = appctx.OrBackground(ctx)
	bucket, key, err := normalizeBucketKey(bucket, key)
	if err != nil {
		return "", err
	}
	if body == nil {
		return "", errs.Wrap(storage.ErrInvalidArgument, "oss: body 不能为 nil")
	}

	putOpts := storage.ApplyPutOptions(opts)
	input := &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Body:   body,
	}
	if putOpts.ContentType != "" {
		input.ContentType = aws.String(putOpts.ContentType)
	}
	if size >= 0 {
		input.ContentLength = aws.Int64(size)
	}

	_, err = s.client.PutObject(ctx, input, s.payloadSignOptions()...)
	if err != nil {
		return "", errs.Wrap(err, "oss: %s 上传对象失败", s.name)
	}
	return normalizedURI(bucket, key), nil
}

// payloadSignOptions 在 HTTP 自定义端点上改为不计算正文哈希。官方 HTTPS 保持 SDK 默认。
func (s *s3Storage) payloadSignOptions() []func(*s3.Options) {
	if !s.httpEndpoint {
		return nil
	}
	return []func(*s3.Options){withUnsignedPayload}
}

// isHTTPEndpoint 判断端点是否为未加密的 HTTP。空端点和 https 都返回 false。
func isHTTPEndpoint(endpoint string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(endpoint)), "http://")
}

// withUnsignedPayload 让 PutObject 使用 UNSIGNED-PAYLOAD，正文只随请求发送一次。
func withUnsignedPayload(o *s3.Options) {
	o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
		return v4.SwapComputePayloadSHA256ForUnsignedPayloadMiddleware(stack)
	})
}

// GetObject 下载对象
func (s *s3Storage) GetObject(ctx context.Context, uri string) (io.ReadCloser, *storage.ObjectMeta, error) {
	ctx = appctx.OrBackground(ctx)
	bucket, key, err := ParseURI(uri)
	if err != nil {
		return nil, nil, err
	}

	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, nil, s3MapError(err, "oss: "+s.name+" 下载对象失败")
	}

	return out.Body, s3ObjectMeta(out.ContentType, out.ContentLength, out.ETag, out.LastModified), nil
}

// DeleteObject 删除对象；不存在时幂等返回 nil
func (s *s3Storage) DeleteObject(ctx context.Context, uri string) error {
	ctx = appctx.OrBackground(ctx)
	bucket, key, err := ParseURI(uri)
	if err != nil {
		return err
	}

	_, err = s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if s3IsNotFound(err) {
			return nil
		}
		return errs.Wrap(err, "oss: %s 删除对象失败", s.name)
	}
	return nil
}

// StatObject 查询对象元数据
func (s *s3Storage) StatObject(ctx context.Context, uri string) (*storage.ObjectMeta, error) {
	ctx = appctx.OrBackground(ctx)
	bucket, key, err := ParseURI(uri)
	if err != nil {
		return nil, err
	}

	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, s3MapError(err, "oss: "+s.name+" 查询对象失败")
	}

	return s3ObjectMeta(out.ContentType, out.ContentLength, out.ETag, out.LastModified), nil
}

func s3ObjectMeta(contentType *string, size *int64, etag *string, modified *time.Time) *storage.ObjectMeta {
	return &storage.ObjectMeta{
		ContentType: aws.ToString(contentType), ContentLength: aws.ToInt64(size),
		ETag: aws.ToString(etag), LastModified: aws.ToTime(modified),
	}
}

// Exists 判断对象是否存在
func (s *s3Storage) Exists(ctx context.Context, uri string) (bool, error) {
	_, err := s.StatObject(ctx, uri)
	if err == nil {
		return true, nil
	}
	if errs.Is(err, storage.ErrNotFound) {
		return false, nil
	}
	return false, err
}

// ObjectURL 返回对象的固定访问 URL
func (s *s3Storage) ObjectURL(uri string) (string, error) {
	return buildObjectURL(s.publicBaseURL, uri)
}

// PresignGet 生成只读预签名 URL
func (s *s3Storage) PresignGet(ctx context.Context, uri string, expiry time.Duration) (string, error) {
	ctx = appctx.OrBackground(ctx)
	bucket, key, err := presignTarget(uri, expiry, s.maxPresignExpiry)
	if err != nil {
		return "", err
	}

	out, err := s.presigner.PresignGetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	}, s3.WithPresignExpires(expiry))
	if err != nil {
		return "", errs.Wrap(err, "oss: %s 生成预签名 URL 失败", s.name)
	}
	return out.URL, nil
}

// s3IsNotFound 判断 AWS S3 错误是否为对象不存在
func s3IsNotFound(err error) bool {
	if err == nil {
		return false
	}
	var nsk *types.NoSuchKey
	if errs.As(err, &nsk) {
		return true
	}
	var nf *types.NotFound
	if errs.As(err, &nf) {
		return true
	}
	var apiErr smithy.APIError
	if errs.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey", "NotFound", "NoSuchBucket":
			return true
		}
	}
	return false
}

// s3MapError 将 S3 错误映射为包内错误；NotFound 映射为 ErrNotFound，其余经 errs.Wrap 包装
func s3MapError(err error, message string) error {
	if s3IsNotFound(err) {
		return errs.Sentinel(storage.ErrNotFound)
	}
	return errs.Wrap(err, "%s", message)
}
