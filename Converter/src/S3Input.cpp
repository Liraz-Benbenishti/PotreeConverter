
#include "S3Input.h"

#include <cstdlib>
#include <iostream>
#include <istream>
#include <memory>
#include <mutex>
#include <unordered_map>

using std::cerr;
using std::endl;

bool isS3Path(const string& path) {
	return path.rfind("s3://", 0) == 0;
}

#ifdef POTREE_WITH_S3

#include <algorithm>
#include <chrono>
#include <cstring>
#include <streambuf>
#include <thread>
#include <vector>

#include <miniocpp/client.h>

namespace {

string getEnv(const char* name) {
	const char* value = std::getenv(name);
	return value ? string(value) : string();
}

void parseS3Path(const string& path, string& bucket, string& key) {
	string rest = path.substr(5); // strip "s3://"
	size_t slash = rest.find('/');

	if (slash == string::npos || slash == 0 || slash + 1 == rest.size()) {
		cerr << "ERROR: invalid S3 path, expected s3://bucket/key: " << path << endl;
		exit(123);
	}

	bucket = rest.substr(0, slash);
	key = rest.substr(slash + 1);
}

// One client for the whole process; minio-cpp's client is thread safe.
// (minio-cpp opens one HTTP connection per request, so the number of connections equals the
// number of GET requests. The stream below keeps that to about one request per task.)
struct S3Client {
	std::unique_ptr<minio::creds::Provider> provider;
	std::unique_ptr<minio::s3::Client> client;

	S3Client() {
		string endpoint = getEnv("AWS_ENDPOINT_URL_S3");
		if (endpoint.empty()) endpoint = getEnv("AWS_ENDPOINT_URL");
		if (endpoint.empty()) endpoint = "https://s3.amazonaws.com";

		string region = getEnv("AWS_REGION");
		if (region.empty()) region = getEnv("AWS_DEFAULT_REGION");

		minio::s3::BaseUrl baseUrl(endpoint, true, region);
		if (!baseUrl) {
			cerr << "ERROR: invalid S3 endpoint '" << endpoint << "': " << baseUrl.Error().String() << endl;
			exit(123);
		}

		if (!getEnv("AWS_ACCESS_KEY_ID").empty() || !getEnv("AWS_ACCESS_KEY").empty()) {
			provider = std::make_unique<minio::creds::EnvAwsProvider>();
		}

		client = std::make_unique<minio::s3::Client>(baseUrl, provider.get());

		if (insecure()) {
			cerr << "WARNING: AWS_S3_INSECURE is set, TLS certificates of " << endpoint << " are not verified." << endl;
			client->IgnoreCertCheck(true);
		}
	}

	static bool insecure() {
		string value = getEnv("AWS_S3_INSECURE");
		std::transform(value.begin(), value.end(), value.begin(), ::tolower);
		return value == "1" || value == "true" || value == "yes";
	}
};

S3Client& sharedClient() {
	static S3Client client;
	return client;
}

constexpr uint64_t smallFetch = 256 * 1024;
constexpr uint64_t maxSequentialFetch = 4 * 1024 * 1024;
constexpr uint64_t maxHintedFetch = 512 * 1024 * 1024;
constexpr int maxAttempts = 5;

using Bytes = std::shared_ptr<const std::vector<char>>;

Bytes getObjectRange(const string& path, const string& bucket, const string& key, uint64_t offset, uint64_t length) {
	auto data = std::make_shared<std::vector<char>>();

	for (int attempt = 1; ; attempt++) {
		data->clear();
		data->reserve(length);

		minio::s3::GetObjectArgs args;
		args.bucket = bucket;
		args.object = key;
		args.offset = size_t(offset);
		args.length = size_t(length);
		args.datafunc = [&data](minio::http::DataFunctionArgs a) -> bool {
			data->insert(data->end(), a.datachunk.begin(), a.datachunk.end());
			return true;
		};

		auto resp = sharedClient().client->GetObject(args);

		if (resp && data->size() == length) return data;

		string reason = resp ? ("got " + std::to_string(data->size()) + " bytes") : resp.error().String();
		if (attempt >= maxAttempts) {
			cerr << "ERROR: S3 read of " << path << " [" << offset << ", +" << length << ") failed: " << reason << endl;
			exit(123);
		}

		cerr << "WARNING: S3 read of " << path << " failed (" << reason << "), retrying" << endl;
		std::this_thread::sleep_for(std::chrono::milliseconds(200 << attempt));
	}
}

// Every reader of a file reads the same small ranges again: the header and VLRs, and for LAZ the
// chunk table. Small fetches are shared between readers so each is downloaded once.
std::mutex smallCacheMutex;
std::unordered_map<string, Bytes> smallCache;

Bytes getSmallRange(const string& path, const string& bucket, const string& key, uint64_t offset, uint64_t length) {
	string id = path + "@" + std::to_string(offset) + "+" + std::to_string(length);
	{
		std::lock_guard<std::mutex> lock(smallCacheMutex);
		auto it = smallCache.find(id);
		if (it != smallCache.end()) return it->second;
	}

	Bytes data = getObjectRange(path, bucket, key, offset, length);

	std::lock_guard<std::mutex> lock(smallCacheMutex);
	if (smallCache.size() >= 256) smallCache.clear(); // at most 64 MB
	smallCache[id] = data;

	return data;
}

// Read-only, seekable streambuf over an S3 object, reading through a window of fetched bytes.
//  - If the caller says which points it will read (setHint), the first fetch inside that byte
//    range downloads the whole range in one request, like reading a batch of points from a file.
//  - Other reads start with a small (shared) fetch; sequential reads double the size, up to 4 MB.
class S3StreamBuf : public std::streambuf {
public:
	S3StreamBuf(const string& path, uint64_t size) : path(path), size(size) {
		parseS3Path(path, bucket, key);
		setg(nullptr, nullptr, nullptr);
	}

	// The next fetch that starts in [start, end) reads `length` bytes, or up to `end` if length is 0.
	void setHint(uint64_t start, uint64_t end, uint64_t length) {
		hintStart = start;
		hintEnd = std::min(end, size);
		hintLength = std::min(length, maxHintedFetch);
		hintPending = hintStart < hintEnd;
	}

	// Copies bytes at offset without moving the read position.
	bool readAt(uint64_t offset, void* target, uint64_t n) {
		if (offset + n > size) return false;

		if (window && offset >= windowStart && offset + n <= windowStart + window->size()) {
			std::memcpy(target, window->data() + (offset - windowStart), n);
		} else {
			Bytes data = getSmallRange(path, bucket, key, offset, std::min(smallFetch, size - offset));
			if (data->size() < n) return false;
			std::memcpy(target, data->data(), n);
		}

		return true;
	}

protected:
	int_type underflow() override {
		if (gptr() < egptr()) {
			return traits_type::to_int_type(*gptr());
		}

		uint64_t pos = currentPos();
		if (pos >= size) {
			return traits_type::eof();
		}

		uint64_t length;
		if (hintPending && pos >= hintStart && pos < hintEnd) {
			hintPending = false;
			length = hintLength > 0 ? hintLength : hintEnd - pos;
			fetchSize = maxSequentialFetch;
		} else {
			bool sequential = window && pos == windowStart + window->size();
			fetchSize = sequential ? std::min(fetchSize * 2, maxSequentialFetch) : smallFetch;
			length = fetchSize;
		}
		length = std::min<uint64_t>(length, size - pos);

		window = length <= smallFetch
			? getSmallRange(path, bucket, key, pos, length)
			: getObjectRange(path, bucket, key, pos, length);
		windowStart = pos;
		setWindow(pos);

		return traits_type::to_int_type(*gptr());
	}

	std::streamsize xsgetn(char* s, std::streamsize n) override {
		std::streamsize total = 0;
		while (total < n) {
			std::streamsize available = egptr() - gptr();
			if (available == 0) {
				if (traits_type::eq_int_type(underflow(), traits_type::eof())) break;
				available = egptr() - gptr();
			}
			std::streamsize count = std::min(available, n - total);
			std::memcpy(s + total, gptr(), count);
			gbump(int(count));
			total += count;
		}
		return total;
	}

	pos_type seekoff(off_type off, std::ios_base::seekdir dir, std::ios_base::openmode which) override {
		int64_t base = 0;
		if (dir == std::ios_base::beg) base = 0;
		else if (dir == std::ios_base::cur) base = int64_t(currentPos());
		else base = int64_t(size);

		return seekpos(pos_type(off_type(base + off)), which);
	}

	pos_type seekpos(pos_type sp, std::ios_base::openmode which) override {
		if (!(which & std::ios_base::in)) return pos_type(off_type(-1));

		int64_t target = int64_t(sp);
		if (target < 0 || uint64_t(target) > size) return pos_type(off_type(-1));

		uint64_t pos = uint64_t(target);
		if (window && pos >= windowStart && pos <= windowStart + window->size()) {
			setWindow(pos);
		} else {
			// Drop the window; the next underflow fetches from here.
			window.reset();
			windowStart = pos;
			setg(nullptr, nullptr, nullptr);
		}

		return pos_type(off_type(pos));
	}

private:
	string path;
	string bucket;
	string key;
	uint64_t size = 0;

	Bytes window; // shared with the small-range cache, never written to
	uint64_t windowStart = 0;
	uint64_t fetchSize = smallFetch;

	bool hintPending = false;
	uint64_t hintStart = 0;
	uint64_t hintEnd = 0;
	uint64_t hintLength = 0;

	void setWindow(uint64_t pos) {
		char* begin = const_cast<char*>(window->data());
		setg(begin, begin + (pos - windowStart), begin + window->size());
	}

	uint64_t currentPos() const {
		if (!window) return windowStart;
		return windowStart + (gptr() - eback());
	}
};

struct S3IStream {
	S3StreamBuf buf;
	std::istream stream;

	S3IStream(const string& path, uint64_t size) : buf(path, size), stream(&buf) {}
};

std::mutex streamsMutex;
std::unordered_map<laszip_POINTER, std::unique_ptr<S3IStream>> openStreams;

std::mutex sizesMutex;
std::unordered_map<string, uint64_t> objectSizes;

// Tells the stream which bytes reading numPoints points from firstPoint will need.
// dataStart is where the point data starts. (Not header->offset_to_point_data: for LAZ, laszip
// subtracts the size of its own VLR from that.)
void hintPointRange(S3StreamBuf& buf, laszip_POINTER reader, bool compressed, uint64_t size, uint64_t dataStart, int64_t firstPoint, int64_t numPoints) {
	laszip_header* header;
	laszip_get_header_pointer(reader, &header);

	uint64_t totalPoints = std::max(uint64_t(header->number_of_point_records), header->extended_number_of_point_records);
	uint64_t recordLength = header->point_data_record_length;
	if (totalPoints == 0 || dataStart >= size) return;

	if (!compressed) {
		uint64_t start = dataStart + uint64_t(firstPoint) * recordLength;
		uint64_t end = start + uint64_t(numPoints) * recordLength;
		buf.setHint(start, end, 0);
	} else {
		// LAZ point data starts with the 64 bit position of the chunk table, which follows the
		// compressed points. The position of a point is unknown before the chunk table is read,
		// so the request size is estimated from the average compressed point size, plus one
		// chunk (seeking starts at the chunk that holds firstPoint) and some margin. The few
		// points that may not fit are read with follow-up requests.
		int64_t chunkTableStart = 0;
		buf.readAt(dataStart, &chunkTableStart, 8);
		uint64_t dataEnd = (chunkTableStart > int64_t(dataStart) && uint64_t(chunkTableStart) <= size) ? chunkTableStart : size;

		double bytesPerPoint = double(dataEnd - dataStart) / double(totalPoints);
		uint64_t length = uint64_t((numPoints + 50'000) * bytesPerPoint * 1.1) + 64 * 1024;
		buf.setHint(dataStart + 8, dataEnd, length);
	}
}

} // namespace

uint64_t s3FileSize(const string& path) {
	{
		std::lock_guard<std::mutex> lock(sizesMutex);
		auto it = objectSizes.find(path);
		if (it != objectSizes.end()) return it->second;
	}

	string bucket, key;
	parseS3Path(path, bucket, key);

	minio::s3::StatObjectArgs args;
	args.bucket = bucket;
	args.object = key;

	auto resp = sharedClient().client->StatObject(args);
	if (!resp) {
		cerr << "ERROR: could not stat S3 object " << path << ": " << resp.error().String() << endl;
		exit(123);
	}

	std::lock_guard<std::mutex> lock(sizesMutex);
	objectSizes[path] = resp->size;

	return resp->size;
}

laszip_I32 openLaszipReader(laszip_POINTER reader, const string& path, laszip_BOOL* is_compressed, int64_t firstPoint, int64_t numPoints) {
	if (!isS3Path(path)) {
		return laszip_open_reader(reader, path.c_str(), is_compressed);
	}

	uint64_t size = s3FileSize(path);
	auto stream = std::make_unique<S3IStream>(path, size);
	laszip_I32 result = laszip_open_reader_stream(reader, stream->stream, is_compressed);

	if (result == 0 && numPoints > 0 && firstPoint >= 0) {
		// laszip_open_reader_stream leaves the stream at the start of the point data.
		uint64_t dataStart = uint64_t(stream->stream.tellg());
		hintPointRange(stream->buf, reader, *is_compressed, size, dataStart, firstPoint, numPoints);
	}

	std::lock_guard<std::mutex> lock(streamsMutex);
	openStreams[reader] = std::move(stream);

	return result;
}

laszip_I32 closeLaszipReader(laszip_POINTER reader) {
	laszip_I32 result = laszip_close_reader(reader);

	std::lock_guard<std::mutex> lock(streamsMutex);
	openStreams.erase(reader);

	return result;
}

#else // POTREE_WITH_S3

static void s3NotSupported(const string& path) {
	cerr << "ERROR: " << path << " is an S3 path, but PotreeConverter was built without S3 support (miniocpp not found)." << endl;
	exit(123);
}

uint64_t s3FileSize(const string& path) {
	s3NotSupported(path);
	return 0;
}

laszip_I32 openLaszipReader(laszip_POINTER reader, const string& path, laszip_BOOL* is_compressed, int64_t, int64_t) {
	if (isS3Path(path)) s3NotSupported(path);

	return laszip_open_reader(reader, path.c_str(), is_compressed);
}

laszip_I32 closeLaszipReader(laszip_POINTER reader) {
	return laszip_close_reader(reader);
}

#endif // POTREE_WITH_S3
