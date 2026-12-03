#pragma once

#include <string>
#include <cstdint>

#include "laszip/laszip_api.h"

using std::string;

// Input files whose path starts with "s3://bucket/key" are read from S3 with
// ranged GET requests. Any other path is opened with laszip_open_reader, exactly
// as before.
//
// S3 settings come from the environment:
//   AWS_ENDPOINT_URL_S3 / AWS_ENDPOINT_URL   e.g. http://localhost:9000 for MinIO/Ceph
//                                            (default: AWS, s3.amazonaws.com)
//   AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN
//                                            (no access key: anonymous requests)
//   AWS_REGION / AWS_DEFAULT_REGION          (unset: looked up from the bucket)
//   SSL_CERT_FILE                            CA bundle for an https endpoint with a private CA
//   AWS_S3_INSECURE=1                        do not verify the https endpoint's certificate

bool isS3Path(const string& path);

// Size in bytes of an s3:// object. Exits on error.
uint64_t s3FileSize(const string& path);

// laszip_open_reader for local paths; laszip_open_reader_stream over S3 for s3:// paths.
// For S3, firstPoint/numPoints say which points the caller will read, so that they are
// downloaded with one request instead of many small ones. Local paths ignore them.
laszip_I32 openLaszipReader(laszip_POINTER reader, const string& path, laszip_BOOL* is_compressed,
	int64_t firstPoint = -1, int64_t numPoints = 0);

// laszip_close_reader, plus releasing the S3 stream that openLaszipReader attached to the reader.
laszip_I32 closeLaszipReader(laszip_POINTER reader);
