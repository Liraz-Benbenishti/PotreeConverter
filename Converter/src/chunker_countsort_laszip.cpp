
#include <iostream>
#include <filesystem>
#include <unordered_map>
#include <deque>
#include <future>
#include <fstream>
#include <thread>
#include <mutex>
#include <memory>
#include <atomic>
#include <print>
#include <cmath>
#include <format>

#include "chunker_countsort_laszip.h"

#include "Attributes.h"
#include "converter_utils.h"
#include "unsuck/unsuck.hpp"
#include "unsuck/TaskPool.hpp"
#include "Vector3.h"
#include "ConcurrentWriter.h"

#include "json/json.hpp"
#include "laszip/laszip_api.h"
#include "LasLoader/LasLoader.h"
#include "PotreeConverter.h"
#include "logger.h"
#include "brotli/encode.h"
#include "brotli/decode.h"

using json = nlohmann::json;

using std::cout;
using std::endl;
using std::unordered_map;
using std::thread;
using std::mutex;
using std::lock_guard;
using std::make_shared;
using std::shared_ptr;
using std::unique_ptr;
using std::atomic_int32_t;
using std::println;
using std::format;

namespace fs = std::filesystem;



namespace chunker_countsort_laszip {

	auto numChunkerThreads = getCpuData().numProcessors;
	auto numFlushThreads = getCpuData().numProcessors;

	// auto numChunkerThreads = 1;
	// auto numFlushThreads = 1;

	int maxPointsPerChunk = 5'000'000;
	int gridSize = 128;
	// chunks larger than this are split by running the count and distribute passes on them, see splitLargeChunks().
	// the indexer sorts the points of a chunk in a 2 GB buffer.
	constexpr int64_t maxChunkBytes = 1'500'000'000;
	mutex mtx_attributes;

	struct Point {
		double x;
		double y;
		double z;
	};

	unordered_map<int, vector<vector<Point>>> buckets;

	ConcurrentWriter* writer = nullptr;

	struct Node {

		string id = "";
		int64_t level = 0;
		int64_t x = 0;
		int64_t y = 0;
		int64_t z = 0;
		int64_t size;
		int64_t numPoints;

		Node(string id, int numPoints) {
			this->id = id;
			this->numPoints = numPoints;
		}
	};

	vector<Node> nodes;

	string toNodeID(int level, int gridSize, int64_t x, int64_t y, int64_t z) {

		string id = "r";

		int currentGridSize = gridSize;
		int lx = x;
		int ly = y;
		int lz = z;

		for (int i = 0; i < level; i++) {

			int index = 0;

			if (lx >= currentGridSize / 2) {
				index = index + 0b100;
				lx = lx - currentGridSize / 2;
			}

			if (ly >= currentGridSize / 2) {
				index = index + 0b010;
				ly = ly - currentGridSize / 2;
			}

			if (lz >= currentGridSize / 2) {
				index = index + 0b001;
				lz = lz - currentGridSize / 2;
			}

			id = id + to_string(index);
			currentGridSize = currentGridSize / 2;
		}

		return id;
	}

	// a chunk of a previous distribute pass. It holds raw points in the output attribute format,
	// either as they are (.bin) or in brotli-compressed batches (.br), see addBuckets().
	bool isChunkFile(string path) {
		return iEndsWith(path, ".bin") || iEndsWith(path, ".br");
	}

	// a part of a chunk file that can be read on its own, with up to 1M points
	struct ChunkBatch {
		int64_t firstByte = 0;
		int64_t numBytes = 0;
		int64_t numPoints = 0;
	};

	vector<ChunkBatch> getChunkBatches(string path, int64_t bpp) {
		constexpr int64_t maxPoints = 1'000'000;

		vector<ChunkBatch> batches;
		int64_t fileSize = fs::file_size(path);

		if (iEndsWith(path, ".bin")) {
			for (int64_t firstByte = 0; firstByte < fileSize; firstByte += maxPoints * bpp) {
				int64_t numBytes = std::min(maxPoints * bpp, fileSize - firstByte);

				batches.push_back({firstByte, numBytes, numBytes / bpp});
			}

			return batches;
		}

		// each compressed batch starts with its uncompressed and compressed size
		std::ifstream file(path, std::ios::binary);
		int64_t firstByte = 0;

		while (firstByte < fileSize) {
			uint64_t sizes[2] = {0, 0};
			file.seekg(firstByte);
			file.read(reinterpret_cast<char*>(sizes), sizeof(sizes));

			int64_t numBytes = sizeof(sizes) + sizes[1];
			int64_t numPoints = sizes[0] / bpp;

			if (!file || firstByte + numBytes > fileSize) {
				logger::ERROR("failed to read chunk " + path);
				exit(123);
			}

			if (batches.empty() || batches.back().numPoints + numPoints > maxPoints) {
				batches.push_back({firstByte, 0, 0});
			}

			batches.back().numBytes += numBytes;
			batches.back().numPoints += numPoints;
			firstByte += numBytes;
		}

		return batches;
	}

	// target must have space for batch.numPoints points
	void readChunkBatch(string path, ChunkBatch batch, int64_t bpp, uint8_t* target) {

		bool isCompressed = iEndsWith(path, ".br");
		vector<uint8_t> compressed(isCompressed ? batch.numBytes : 0);

		std::ifstream file(path, std::ios::binary);
		file.seekg(batch.firstByte);
		file.read(reinterpret_cast<char*>(isCompressed ? compressed.data() : target), batch.numBytes);

		bool success = bool(file);
		int64_t targetSize = batch.numPoints * bpp;
		int64_t targetOffset = 0;

		for (int64_t offset = 0; success && offset < int64_t(compressed.size());) {
			uint64_t sizes[2];
			memcpy(sizes, compressed.data() + offset, sizeof(sizes));
			offset += sizeof(sizes);

			size_t decodedSize = targetSize - targetOffset;
			auto result = BrotliDecoderDecompress(sizes[1], compressed.data() + offset, &decodedSize, target + targetOffset);
			success = result == BROTLI_DECODER_RESULT_SUCCESS && decodedSize == sizes[0];

			offset += sizes[1];
			targetOffset += decodedSize;
		}

		if (!success) {
			logger::ERROR("failed to read chunk " + path);
			exit(123);
		}
	}

	template<class T>
	double asDouble(uint8_t* data) {
		T value = reinterpret_cast<T*>(data)[0];

		return double(value);
	}


	// grid contains index of node in nodes
	struct NodeLUT {
		int64_t gridSize;
		vector<int> grid;
	};

	vector<std::atomic_int32_t> countPointsInCells(vector<Source> sources, Vector3 min, Vector3 max, int64_t gridSize, State& state, Attributes& outputAttributes, Monitor* monitor) {

		cout << endl;
		cout << "=======================================" << endl;
		cout << "=== COUNTING                           " << endl;
		cout << "=======================================" << endl;

		auto tStart = now();

		vector<std::atomic_int32_t> grid(gridSize * gridSize * gridSize);

		struct Task{
			string path;
			int64_t id;
			int64_t totalPoints = 0;
			int64_t firstPoint;
			int64_t firstByte;
			int64_t numBytes;
			int64_t numPoints;
			int64_t bpp;
			Vector3 scale;
			Vector3 offset;
			Vector3 min;
			Vector3 max;
			ChunkBatch chunkBatch;
		};

		auto processor = [gridSize, &grid, tStart, &state, &outputAttributes, monitor](shared_ptr<Task> task){
			string path = task->path;
			int64_t start = task->firstByte;
			int64_t numBytes = task->numBytes;
			int64_t numToRead = task->numPoints;
			int64_t bpp = task->bpp;
			//Vector3 scale = task->scale;
			//Vector3 offset = task->offset;
			Vector3 min = task->min;
			Vector3 max = task->max;

			string filename = fs::path(task->path).filename().string();

			stringstream ss;
			ss << "counting " << filename 
				<< ", first point: " << formatNumber(task->firstPoint)
				<< ", num points: " << formatNumber(task->numPoints);

			logger::INFO(ss.str());
			thread_local unique_ptr<void, void(*)(void*)> buffer(nullptr, free);
			thread_local int64_t bufferSize = -1;

			{ // sanity checks
				if(numBytes < 0){
					logger::ERROR("invalid malloc size: " + formatNumber(numBytes));
				}
			}

			if (bufferSize < numBytes){
				buffer.reset(malloc(numBytes));
				bufferSize = numBytes;
			}

			bool isChunk = isChunkFile(path);
			uint8_t* chunkData = reinterpret_cast<uint8_t*>(buffer.get());

			laszip_POINTER laszip_reader;
			if (isChunk) {
				readChunkBatch(path, task->chunkBatch, bpp, chunkData);
			} else {
				laszip_BOOL is_compressed = iEndsWith(path, ".laz") ? 1 : 0;
				laszip_BOOL request_reader = 1;

				laszip_create(&laszip_reader);
				laszip_request_compatibility_mode(laszip_reader, request_reader);
				laszip_open_reader(laszip_reader, path.c_str(), &is_compressed);
				auto result = laszip_seek_point(laszip_reader, task->firstPoint);

				if (result != 0) {
					println("ERROR: laszip_seek_point failed. Currupt chunk table?");
					println("ERROR: could not read file {}", path);
					exit(623452356);
				}
			}

			double cubeSize = (max - min).max();
			Vector3 size = { cubeSize, cubeSize, cubeSize };
			max = min + cubeSize;

			double dGridSize = double(gridSize);

			double coordinates[3];

			auto posScale = outputAttributes.posScale;
			auto posOffset = outputAttributes.posOffset;

			for (int i = 0; i < numToRead; i++) {
				int64_t pointOffset = i * bpp;

				double x, y, z;
				int32_t X, Y, Z;

				if (isChunk) {
					// chunk points already hold the integer coordinates of the output scale/offset
					memcpy(&X, chunkData + pointOffset + 0, 4);
					memcpy(&Y, chunkData + pointOffset + 4, 4);
					memcpy(&Z, chunkData + pointOffset + 8, 4);

					x = double(X) * posScale.x + posOffset.x;
					y = double(Y) * posScale.y + posOffset.y;
					z = double(Z) * posScale.z + posOffset.z;
				} else {
					laszip_read_point(laszip_reader);
					laszip_get_coordinates(laszip_reader, coordinates);

					// transfer las integer coordinates to new scale/offset/box values
					x = coordinates[0];
					y = coordinates[1];
					z = coordinates[2];

					X = int32_t((x - posOffset.x) / posScale.x);
					Y = int32_t((y - posOffset.y) / posScale.y);
					Z = int32_t((z - posOffset.z) / posScale.z);
				}

				{

					double ux = (double(X) * posScale.x + posOffset.x - min.x) / size.x;
					double uy = (double(Y) * posScale.y + posOffset.y - min.y) / size.y;
					double uz = (double(Z) * posScale.z + posOffset.z - min.z) / size.z;

					// we compare bounds of scaled values, 
					// but scaled values may move slightly out of bounds due to float errors
					// Try to fix by allowing points which are a tiny bit outside the box. 
					double upperBound = std::nextafter(1.0, 2.0);

					bool inBox = ux >= 0.0 && uy >= 0.0 && uz >= 0.0;
					inBox = inBox && ux <= upperBound && uy <= upperBound && uz <= upperBound;

					// points of a chunk may be a tiny bit outside the chunk box due to float errors, they go to the border cells.
					if (!inBox && !isChunk) {
						stringstream ss;
						ss << "encountered point outside bounding box." << endl;
						ss << "box.min: " << min.toString() << endl;
						ss << "box.max: " << max.toString() << endl;
						ss << "point: " << Vector3(x, y, z).toString() << endl;
						ss << "file: " << path << endl;
						ss << "PotreeConverter requires a valid bounding box to operate." << endl;
						ss << "Please try to repair the bounding box, e.g. using lasinfo with the -repair_bb argument." << endl;
						logger::ERROR(ss.str());

						exit(123);
					}

					int64_t ix = int64_t(std::min(dGridSize * ux, dGridSize - 1.0));
					int64_t iy = int64_t(std::min(dGridSize * uy, dGridSize - 1.0));
					int64_t iz = int64_t(std::min(dGridSize * uz, dGridSize - 1.0));

					int64_t index = ix + iy * gridSize + iz * gridSize * gridSize;

					grid[index]++;
				}

			}

			if (!isChunk) {
				laszip_close_reader(laszip_reader);
				laszip_destroy(laszip_reader);
			}

			static int64_t pointsProcessed = 0;
			pointsProcessed += task->numPoints;

			state.name = "COUNTING";
			state.pointsProcessed = pointsProcessed;
			state.duration = now() - tStart;

			//cout << ("end: " + formatNumber(dbgCurr)) << endl;
		};

		TaskPool<Task> pool(numChunkerThreads, processor);

		auto tStartTaskAssembly = now();

		// Sanity Check
		bool hasInvalidFiles = false;
		for_each(execution::par, sources.begin(), sources.end(), [&](Source& source){
			if (isChunkFile(source.path)) {
				return;
			}

			laszip_POINTER laszip_reader;
			laszip_header* header;
			laszip_BOOL request_reader = 1;
			laszip_BOOL is_compressed = iEndsWith(source.path, ".laz") ? 1 : 0;

			laszip_create(&laszip_reader);
			laszip_request_compatibility_mode(laszip_reader, request_reader);
			laszip_open_reader(laszip_reader, source.path.c_str(), &is_compressed);
			laszip_get_header_pointer(laszip_reader, &header);

			// Check if chunk table is corrupted.
			// Corrupt chunk tables have caused stackoverflows in LASreadPoint::search_chunk_table before
			// - Invalid chunk table leads to number_chunks being 0
			// - search_chunk_table is called with lower: 0 and upper: 0
			// - These arguments make search_chunk_table recurse infinitely
			int64_t numPoints = std::max(uint64_t(header->number_of_point_records), header->extended_number_of_point_records);
			int64_t seekLocation = numPoints - numPoints % 50'000ll; // Seek to last multiple of 50k (typical chunk size)

			auto result = laszip_seek_point(laszip_reader, seekLocation);
			if(result != 0){
				println("ERROR: Encountered a non-seekable file. Does it have a corrupted chunk table? file: {}", source.path);
				hasInvalidFiles = true;
			}

			laszip_close_reader(laszip_reader);
			laszip_destroy(laszip_reader);
		});

		if(hasInvalidFiles){
			println("Canceling conversion because invalid files were encountered. ");
			exit(3526345);
		}

		int64_t numTotalTasksSubmitted = 0;
		
		for (auto source : sources) {
		//auto parallel = std::execution::par;
		//for_each(parallel, paths.begin(), paths.end(), [&mtx, &sources](string path) {

			if (isChunkFile(source.path)) {
				int64_t bpp = outputAttributes.bytes;

				for (ChunkBatch batch : getChunkBatches(source.path, bpp)) {
					auto task = make_shared<Task>();
					task->path = source.path;
					task->firstPoint = 0;
					task->firstByte = batch.firstByte;
					task->numBytes = batch.numPoints * bpp;
					task->numPoints = batch.numPoints;
					task->bpp = bpp;
					task->min = min;
					task->max = max;
					task->chunkBatch = batch;

					pool.addTask(task);
				}

				continue;
			}

			laszip_POINTER laszip_reader;
			laszip_header* header;
			//laszip_point* point;
			{
				laszip_create(&laszip_reader);

				laszip_BOOL request_reader = 1;
				laszip_BOOL is_compressed = iEndsWith(source.path, ".laz") ? 1 : 0;

				laszip_request_compatibility_mode(laszip_reader, request_reader);
				laszip_open_reader(laszip_reader, source.path.c_str(), &is_compressed);
				laszip_get_header_pointer(laszip_reader, &header);

				// Check if chunk table is corrupted.
				// Corrupt chunk tables have caused stackoverflows in LASreadPoint::search_chunk_table before
				// - Invalid chunk table leads to number_chunks being 0
				// - search_chunk_table is called with lower: 0 and upper: 0
				// - These arguments make search_chunk_table recurse infinitely
				int64_t numPoints = std::max(uint64_t(header->number_of_point_records), header->extended_number_of_point_records);
				int64_t seekLocation = numPoints - numPoints % 50'000ll; // Seek to last multiple of 50k (typical chunk size)

				auto result = laszip_seek_point(laszip_reader, seekLocation);
				if(result != 0){
					println("ERROR: Encountered a non-seekable file. Does it have a corrupted chunk table? file: {}", source.path);
				}
			}
			
			int64_t bpp = header->point_data_record_length;
			int64_t numPoints = std::max(uint64_t(header->number_of_point_records), header->extended_number_of_point_records);

			int64_t pointsLeft = numPoints;
			int64_t batchSize = 1'000'000;
			int64_t numRead = 0;

			while (pointsLeft > 0) {

				int64_t numToRead;
				if (pointsLeft < batchSize) {
					numToRead = pointsLeft;
					pointsLeft = 0;
				} else {
					numToRead = batchSize;
					pointsLeft = pointsLeft - batchSize;
				}
				
				int64_t firstByte = header->offset_to_point_data + numRead * bpp;
				int64_t numBytes = numToRead * bpp;

				auto task = make_shared<Task>();
				task->path = source.path;
				task->totalPoints = numPoints;
				task->firstPoint = numRead;
				task->firstByte = firstByte;
				task->numBytes = numBytes;
				task->numPoints = numToRead;
				task->bpp = header->point_data_record_length; 
				task->id = numTotalTasksSubmitted;
				//task->scale = { header->x_scale_factor, header->y_scale_factor, header->z_scale_factor };
				//task->offset = { header->x_offset, header->y_offset, header->z_offset };
				task->min = min;
				task->max = max;

				pool.addTask(task);
				numTotalTasksSubmitted++;

				numRead += batchSize;
			}

			laszip_close_reader(laszip_reader);
			laszip_destroy(laszip_reader);
		}

		printElapsedTime("tStartTaskAssembly", tStartTaskAssembly);

		pool.waitTillEmpty();
		pool.close();

		printElapsedTime("countPointsInCells", tStart);

		double duration = now() - tStart;

		cout << "finished counting in " << formatNumber(duration) << "s" << endl;
		cout << "=======================================" << endl;

		{
			double duration = now() - tStart;
			state.values["duration(chunking-count)"] = formatNumber(duration, 3);
		}


		return std::move(grid);
	}

	// compresses points to one batch of a .br chunk
	shared_ptr<Buffer> compressBatch(shared_ptr<Buffer> buffer) {

		int quality = 5;
		int lgwin = BROTLI_DEFAULT_WINDOW;
		auto mode = BROTLI_DEFAULT_MODE;
		uint8_t* input_buffer = buffer->data_u8;
		size_t input_size = buffer->size;

		size_t encoded_size = input_size * 1.5 + 1'000;
		shared_ptr<Buffer> outputBuffer = make_shared<Buffer>(encoded_size);
		uint8_t* encoded_buffer = outputBuffer->data_u8;

		BROTLI_BOOL success = BROTLI_FALSE;

		for (int i = 0; i < 5; i++) {
			success = BrotliEncoderCompress(quality, lgwin, mode, input_size, input_buffer, &encoded_size, encoded_buffer);

			if (success == BROTLI_TRUE) {
				break;
			} else {
				encoded_size = (encoded_size + 1024) * 1.5;
				outputBuffer = make_shared<Buffer>(encoded_size);
				encoded_buffer = outputBuffer->data_u8;

				logger::WARN("reserved encoded_buffer size was too small. Trying again with size " + formatNumber(encoded_size) + ".");
			}
		}

		if (success == BROTLI_FALSE) {
			// stringstream ss;
			// ss << "failed to compress node " << node->name << ". aborting conversion." ;
			// logger::ERROR(ss.str());

			exit(123);
		}

		// let's store compressed and uncompressed size of each batch, 
		// so that we know how much mem to allocate during decompression
		uint64_t uncompressedeSize = buffer->size;
		uint64_t compressedeSize = encoded_size;
		shared_ptr<Buffer> out = make_shared<Buffer>(16 + encoded_size);
		memcpy(out->data_u8 +  0, &uncompressedeSize, 8);
		memcpy(out->data_u8 +  8, &compressedeSize, 8);
		memcpy(out->data_u8 + 16, encoded_buffer, encoded_size);

		float ratio = double(out->size) / double(buffer->size);

		// println("available_in:  {}", available_in);
		// println("available_out: {}", available_out);
		// println("total_out: {}", total_out);
		// println("outPath: {}", outPath);
		int iRatio = int(100.0 * ratio);
		//println("compression ratio: {} %", iRatio);
		
		//{ // DEBUG
		//	lock_guard<mutex> lock(mtx_dbg_compress);

		//	totalUncompressed += input_size;
		//	totalCompressed += encoded_size;
		//}

		return out;
	}

	void addBuckets(string chunkDir, vector<shared_ptr<Buffer>>& newBuckets, bool compressChunks) {

		for(int nodeIndex = 0; nodeIndex < nodes.size(); nodeIndex++){

			if (newBuckets[nodeIndex]->size == 0) {
				continue;
			}

			auto& node = nodes[nodeIndex];
			auto buffer = newBuckets[nodeIndex];

			if(!compressChunks){
				string path = chunkDir + "/" + node.id + ".bin";

				writer->write(path, buffer);
			}else{
				
				string path = chunkDir + "/" + node.id + ".br";

				writer->write(path, compressBatch(buffer));

				// writer->write(path, buffer);
			}

			

		}
	}

	vector<function<void(int64_t)>> createAttributeHandlers(laszip_header* header, uint8_t* data, laszip_point* point, Attributes& inputAttributes, Attributes& outputAttributes) {

		vector<function<void(int64_t)>> handlers;
		int attributeOffset = 0;

		// reset min/max, we're writing the values to a per-thread copy anyway
		for (auto& attribute : outputAttributes.list) {
			attribute.min = { Infinity, Infinity, Infinity };
			attribute.max = { -Infinity, -Infinity, -Infinity };
		}

		{ // STANDARD LAS ATTRIBUTES

			int offsetRGB = outputAttributes.getOffset("rgb");
			Attribute* attributeRGB = outputAttributes.get("rgb");
			auto rgb = [data, point, header, offsetRGB, attributeRGB](int64_t offset) {
				if (offsetRGB >= 0) {

					uint16_t rgb[] = { 0, 0, 0 };
					memcpy(rgb, &point->rgb, 6);
					memcpy(data + offset + offsetRGB, rgb, 6);
					
					attributeRGB->min.x = std::min(attributeRGB->min.x, double(rgb[0]));
					attributeRGB->min.y = std::min(attributeRGB->min.y, double(rgb[1]));
					attributeRGB->min.z = std::min(attributeRGB->min.z, double(rgb[2]));

					attributeRGB->max.x = std::max(attributeRGB->max.x, double(rgb[0]));
					attributeRGB->max.y = std::max(attributeRGB->max.y, double(rgb[1]));
					attributeRGB->max.z = std::max(attributeRGB->max.z, double(rgb[2]));
				}
			};

			int offsetIntensity = outputAttributes.getOffset("intensity");
			Attribute* attributeIntensity = outputAttributes.get("intensity");
			auto intensity = [data, point, header, offsetIntensity, attributeIntensity](int64_t offset) {
				memcpy(data + offset + offsetIntensity, &point->intensity, 2);

				attributeIntensity->min.x = std::min(attributeIntensity->min.x, double(point->intensity));
				attributeIntensity->max.x = std::max(attributeIntensity->max.x, double(point->intensity));
			};

			int offsetReturnNumber = outputAttributes.getOffset("return number");
			Attribute* attributeReturnNumber = outputAttributes.get("return number");
			auto returnNumber = [data, point, header, offsetReturnNumber, attributeReturnNumber](int64_t offset) {
				uint8_t value = point->return_number;

				memcpy(data + offset + offsetReturnNumber, &value, 1);

				attributeReturnNumber->min.x = std::min(attributeReturnNumber->min.x, double(value));
				attributeReturnNumber->max.x = std::max(attributeReturnNumber->max.x, double(value));
			};

			int offsetNumberOfReturns = outputAttributes.getOffset("number of returns");
			Attribute* attributeNumberOfReturns = outputAttributes.get("number of returns");
			auto numberOfReturns = [data, point, header, offsetNumberOfReturns, attributeNumberOfReturns](int64_t offset) {
				uint8_t value = point->number_of_returns;

				memcpy(data + offset + offsetNumberOfReturns, &value, 1);

				attributeNumberOfReturns->min.x = std::min(attributeNumberOfReturns->min.x, double(value));
				attributeNumberOfReturns->max.x = std::max(attributeNumberOfReturns->max.x, double(value));
			};

			int offsetScanAngleRank = outputAttributes.getOffset("scan angle rank");
			Attribute* attributeScanAngleRank = outputAttributes.get("scan angle rank");
			auto scanAngleRank = [data, point, header, offsetScanAngleRank, attributeScanAngleRank](int64_t offset) {
				memcpy(data + offset + offsetScanAngleRank, &point->scan_angle_rank, 1);

				attributeScanAngleRank->min.x = std::min(attributeScanAngleRank->min.x, double(point->scan_angle_rank));
				attributeScanAngleRank->max.x = std::max(attributeScanAngleRank->max.x, double(point->scan_angle_rank));
			};

			int offsetScanAngle= outputAttributes.getOffset("scan angle");
			Attribute* attributeScanAngle = outputAttributes.get("scan angle");
			auto scanAngle = [data, point, header, offsetScanAngle, attributeScanAngle](int64_t offset) {
				memcpy(data + offset + offsetScanAngle, &point->extended_scan_angle, 2);

				attributeScanAngle->min.x = std::min(attributeScanAngle->min.x, double(point->extended_scan_angle));
				attributeScanAngle->max.x = std::max(attributeScanAngle->max.x, double(point->extended_scan_angle));
			};

			int offsetUserData = outputAttributes.getOffset("user data");
			Attribute* attributeUserData = outputAttributes.get("user data");
			auto userData = [data, point, header, offsetUserData, attributeUserData](int64_t offset) {
				memcpy(data + offset + offsetUserData, &point->user_data, 1);

				attributeUserData->min.x = std::min(attributeUserData->min.x, double(point->user_data));
				attributeUserData->max.x = std::max(attributeUserData->max.x, double(point->user_data));
			};

			int offsetClassification = outputAttributes.getOffset("classification");
			Attribute* attributeClassification = outputAttributes.get("classification");
			auto classification = [data, point, header, offsetClassification, attributeClassification](int64_t offset) {
				
				uint8_t value = 0;
				if (point->extended_classification > 31){
					value = point->extended_classification;
				}else{
					value = point->classification;
				}

				data[offset + offsetClassification] = value;
				attributeClassification->histogram[value]++;

				attributeClassification->min.x = std::min(attributeClassification->min.x, double(value));
				attributeClassification->max.x = std::max(attributeClassification->max.x, double(value));
			};

			int offsetSourceId = outputAttributes.getOffset("point source id");
			Attribute* attributePointSourceId = outputAttributes.get("point source id");
			auto pointSourceId = [data, point, header, offsetSourceId, attributePointSourceId](int64_t offset) {
				memcpy(data + offset + offsetSourceId, &point->point_source_ID, 2);

				attributePointSourceId->min.x = std::min(attributePointSourceId->min.x, double(point->point_source_ID));
				attributePointSourceId->max.x = std::max(attributePointSourceId->max.x, double(point->point_source_ID));
			};

			int offsetGpsTime= outputAttributes.getOffset("gps-time");
			Attribute* attributeGpsTime = outputAttributes.get("gps-time");
			auto gpsTime = [data, point, header, offsetGpsTime, attributeGpsTime](int64_t offset) {
				memcpy(data + offset + offsetGpsTime, &point->gps_time, 8);

				attributeGpsTime->min.x = std::min(attributeGpsTime->min.x, point->gps_time);
				attributeGpsTime->max.x = std::max(attributeGpsTime->max.x, point->gps_time);
			};

			int offsetClassificationFlags = outputAttributes.getOffset("classification flags");
			Attribute* attributeClassificationFlags = outputAttributes.get("classification flags");
			auto classificationFlags = [data, point, header, offsetClassificationFlags, attributeClassificationFlags](int64_t offset) {
				uint8_t value = point->extended_classification_flags;

				memcpy(data + offset + offsetClassificationFlags, &value, 1);

				attributeClassificationFlags->min.x = std::min(attributeClassificationFlags->min.x, double(point->extended_classification_flags));
				attributeClassificationFlags->max.x = std::max(attributeClassificationFlags->max.x, double(point->extended_classification_flags));
			};
			
			int offsetNIR = outputAttributes.getOffset("NIR");
			Attribute* attributeNIR = outputAttributes.get("NIR");
			auto nir = [data, point, header, offsetNIR, attributeNIR](int64_t offset) {
				uint16_t value = point->rgb[3];

				memcpy(data + offset + offsetNIR, &value, 2);

				attributeNIR->min.x = std::min(attributeNIR->min.x, double(value));
				attributeNIR->max.x = std::max(attributeNIR->max.x, double(value));
			};

			unordered_map<string, function<void(int64_t)>> mapping = {
				{"rgb", rgb},
				{"intensity", intensity},
				{"return number", returnNumber},
				{"number of returns", numberOfReturns},
				{"classification", classification},
				{"scan angle rank", scanAngleRank},
				{"scan angle", scanAngle},
				{"user data", userData},
				{"point source id", pointSourceId},
				{"gps-time", gpsTime},
				{"classification flags", classificationFlags},
				{"NIR", nir},
			};

			for (auto& attribute : inputAttributes.list) {

				attributeOffset += attribute.size;

				if (attribute.name == "position") {
					continue;
				}

				bool standardMappingExists = mapping.find(attribute.name) != mapping.end();
				bool isIncludedInOutput = outputAttributes.get(attribute.name) != nullptr;
				if (standardMappingExists && isIncludedInOutput) {
					handlers.push_back(mapping[attribute.name]);
				}
			}
		}

		{ // EXTRA ATTRIBUTES

			// mapping from las format to index of first extra attribute
			// +1 for all formats with returns, which is split into return number and number of returns
			unordered_map<int, int> formatToExtraIndex = {
				{0, 8},
				{1, 9},
				{2, 9},
				{3, 10},
				{4, 14},
				{5, 15},
				{6, 10},
				{7, 11},
				{8, 12},
			};

			bool noMapping = formatToExtraIndex.find(header->point_data_format) == formatToExtraIndex.end();
			if (noMapping) {
				string msg = "ERROR: las format not supported: " + formatNumber(header->point_data_format) + "\n";
				cout << msg;

				exit(123);
			}

			// handle extra bytes individually to compute per-attribute information
			int firstExtraIndex = formatToExtraIndex[header->point_data_format];
			int sourceOffset = 0;

			for (int i = firstExtraIndex; i < inputAttributes.list.size(); i++) {
				Attribute& inputAttribute = inputAttributes.list[i];
				Attribute* attribute = outputAttributes.get(inputAttribute.name);
				int targetOffset = outputAttributes.getOffset(inputAttribute.name);

				int attributeSize = inputAttribute.size;

				if (attribute != nullptr) {
					auto handleAttribute = [data, point, header, attributeSize, targetOffset, sourceOffset, attribute](int64_t offset) {
						memcpy(data + offset + targetOffset, point->extra_bytes + sourceOffset, attributeSize);

						std::function<double(uint8_t*)> f;

						// TODO: shouldn't use DOUBLE as a unifying type
						// it won't work with uint64_t and int64_t
						if (attribute->type == AttributeType::INT8) {
							f = asDouble<int8_t>;
						} else if (attribute->type == AttributeType::INT16) {
							f = asDouble<int16_t>;
						} else if (attribute->type == AttributeType::INT32) {
							f = asDouble<int32_t>;
						} else if (attribute->type == AttributeType::INT64) {
							f = asDouble<int64_t>;
						} else if (attribute->type == AttributeType::UINT8) {
							f = asDouble<uint8_t>;
						} else if (attribute->type == AttributeType::UINT16) {
							f = asDouble<uint16_t>;
						} else if (attribute->type == AttributeType::UINT32) {
							f = asDouble<uint32_t>;
						} else if (attribute->type == AttributeType::UINT64) {
							f = asDouble<uint64_t>;
						} else if (attribute->type == AttributeType::FLOAT) {
							f = asDouble<float>;
						} else if (attribute->type == AttributeType::DOUBLE) {
							f = asDouble<double>;
						}

						if (attribute->numElements == 1) {
							double x = f(point->extra_bytes + sourceOffset);

							attribute->min.x = std::min(attribute->min.x, x);
							attribute->max.x = std::max(attribute->max.x, x);
						} else if (attribute->numElements == 2) {
							double x = f(point->extra_bytes + sourceOffset + 0 * attribute->elementSize);
							double y = f(point->extra_bytes + sourceOffset + 1 * attribute->elementSize);

							attribute->min.x = std::min(attribute->min.x, x);
							attribute->min.y = std::min(attribute->min.y, y);
							attribute->max.x = std::max(attribute->max.x, x);
							attribute->max.y = std::max(attribute->max.y, y);

						} else if (attribute->numElements == 3) {
							double x = f(point->extra_bytes + sourceOffset + 0 * attribute->elementSize);
							double y = f(point->extra_bytes + sourceOffset + 1 * attribute->elementSize);
							double z = f(point->extra_bytes + sourceOffset + 2 * attribute->elementSize);

							attribute->min.x = std::min(attribute->min.x, x);
							attribute->min.y = std::min(attribute->min.y, y);
							attribute->min.z = std::min(attribute->min.z, z);
							attribute->max.x = std::max(attribute->max.x, x);
							attribute->max.y = std::max(attribute->max.y, y);
							attribute->max.z = std::max(attribute->max.z, z);
						}


					};

					handlers.push_back(handleAttribute);
				}

				sourceOffset += inputAttribute.size;
			}

		}


		return handlers;

	}

	void distributePoints(
		Options& options,
		vector<Source> sources, 
		Vector3 min, 
		Vector3 max, 
		string chunkDir, 
		NodeLUT& lut, 
		State& state, 
		Attributes& outputAttributes, 
		Monitor* monitor
	) {

		cout << endl;
		cout << "=======================================" << endl;
		cout << "=== CREATING CHUNKS                    " << endl;
		cout << "=======================================" << endl;

		auto tStart = now();

		state.pointsProcessed = 0;
		state.bytesProcessed = 0;
		state.duration = 0;

		writer = new ConcurrentWriter(numFlushThreads, state);

		printElapsedTime("distributePoints0", tStart);

		vector<std::atomic_int32_t> counters(nodes.size());

		struct Task {
			string path;
			int64_t maxBatchSize;
			int64_t batchSize;
			int64_t firstPoint;
			NodeLUT* lut;
			Vector3 scale;
			Vector3 offset;
			Vector3 min;
			Vector3 max;
			Attributes inputAttributes;
			ChunkBatch chunkBatch;
		};

		mutex mtx_push_point;

		printElapsedTime("distributePoints1", tStart);

		auto processor = [&options, &mtx_push_point, &counters, chunkDir, &state, tStart, &outputAttributes](shared_ptr<Task> task) {

			auto path = task->path;
			auto batchSize = task->batchSize;
			auto* lut = task->lut;
			auto bpp = outputAttributes.bytes;
			auto numBytes = bpp * batchSize;
			Vector3 scale = task->scale;
			Vector3 offset = task->offset;
			Vector3 min = task->min;
			Vector3 max = task->max;
			Attributes inputAttributes = task->inputAttributes;

			auto gridSize = lut->gridSize;
			auto& grid = lut->grid;


			thread_local unique_ptr<void, void(*)(void*)> buffer(nullptr, free);
			thread_local int64_t bufferSize = -1;

			{ // sanity checks
				if(numBytes < 0){
					logger::ERROR("invalid malloc size: " + formatNumber(numBytes));

				}
			}

			if (bufferSize < numBytes) {
				buffer.reset(malloc(numBytes));
				bufferSize = numBytes;
			}

			uint8_t* data = reinterpret_cast<uint8_t*>(buffer.get());
			// memset necessary if attribute handlers don't set all values. 
			// previous handlers from input with different point formats
			// may have set the values before.
			memset(data, 0, bufferSize); 

			writer->waitUntilMemoryBelow(2'000);

			int pointFormat = -1;
			// per-thread copy of outputAttributes to compute min/max in a thread-safe way
			// will be merged to global outputAttributes instance at the end of this function
			Attributes outputAttributesCopy = outputAttributes;
			
			for(auto& attribute: outputAttributesCopy.list){
				if(attribute.name == "classification"){
					for(int i = 0; i < attribute.histogram.size(); i++){
						attribute.histogram[i] = 0;
					}
				}
			}

			if (isChunkFile(path)) {
				// chunk points are already in the output attribute format
				readChunkBatch(path, task->chunkBatch, bpp, data);
			} else {
				laszip_POINTER laszip_reader;
				laszip_header* header;
				laszip_point* point;

				laszip_BOOL request_reader = 1;
				laszip_BOOL is_compressed = iEndsWith(path, ".laz") ? 1 : 0;

				laszip_create(&laszip_reader);
				laszip_request_compatibility_mode(laszip_reader, request_reader);
				laszip_open_reader(laszip_reader, path.c_str(), &is_compressed);
				laszip_get_header_pointer(laszip_reader, &header);
				laszip_get_point_pointer(laszip_reader, &point);

				laszip_seek_point(laszip_reader, task->firstPoint);
				
				auto attributeHandlers = createAttributeHandlers(header, data, point, inputAttributes, outputAttributesCopy);

				double coordinates[3];
				auto aPosition = outputAttributesCopy.get("position");

				for (int64_t i = 0; i < batchSize; i++) {
					laszip_read_point(laszip_reader);
					laszip_get_coordinates(laszip_reader, coordinates);

					int64_t offset = i * outputAttributes.bytes;

					{ // copy position
						double x = coordinates[0];
						double y = coordinates[1];
						double z = coordinates[2];

						int32_t X = int32_t((x - outputAttributes.posOffset.x) / scale.x);
						int32_t Y = int32_t((y - outputAttributes.posOffset.y) / scale.y);
						int32_t Z = int32_t((z - outputAttributes.posOffset.z) / scale.z);

						memcpy(data + offset + 0, &X, 4);
						memcpy(data + offset + 4, &Y, 4);
						memcpy(data + offset + 8, &Z, 4);

						aPosition->min.x = std::min(aPosition->min.x, x);
						aPosition->min.y = std::min(aPosition->min.y, y);
						aPosition->min.z = std::min(aPosition->min.z, z);

						aPosition->max.x = std::max(aPosition->max.x, x);
						aPosition->max.y = std::max(aPosition->max.y, y);
						aPosition->max.z = std::max(aPosition->max.z, z);
					}

					// copy other attributes
					for (auto& handler : attributeHandlers) {
						handler(offset);
					}

				}

				pointFormat = header->point_data_format;

				laszip_close_reader(laszip_reader);
				laszip_destroy(laszip_reader);
			}

			double cubeSize = (max - min).max();
			Vector3 size = { cubeSize, cubeSize, cubeSize };
			max = min + cubeSize;

			double dGridSize = double(gridSize);

			auto toIndex = [data, &outputAttributes, scale, gridSize, dGridSize, size, min](int64_t pointOffset) {
				int32_t* xyz = reinterpret_cast<int32_t*>(&data[0] + pointOffset);

				int32_t X = xyz[0];
				int32_t Y = xyz[1];
				int32_t Z = xyz[2];

				double ux = (double(X) * scale.x + outputAttributes.posOffset.x - min.x) / size.x;
				double uy = (double(Y) * scale.y + outputAttributes.posOffset.y - min.y) / size.y;
				double uz = (double(Z) * scale.z + outputAttributes.posOffset.z - min.z) / size.z;

				int64_t ix = int64_t(std::min(dGridSize * ux, dGridSize - 1.0));
				int64_t iy = int64_t(std::min(dGridSize * uy, dGridSize - 1.0));
				int64_t iz = int64_t(std::min(dGridSize * uz, dGridSize - 1.0));

				int64_t index = ix + iy * gridSize + iz * gridSize * gridSize;

				return index;
			};
			
			// COUNT POINTS PER BUCKET
			vector<int64_t> counts(nodes.size(), 0);
			for (int64_t i = 0; i < batchSize; i++) {
				auto index = toIndex(i * bpp);

				auto nodeIndex = grid[index];

				// ERROR
				if (nodeIndex == -1) {

					int32_t* xyz = reinterpret_cast<int32_t*>(&data[0] + i * bpp);

					auto x = xyz[0];
					auto y = xyz[1];
					auto z = xyz[2];

					double ux = (xyz[0] * scale.x + outputAttributes.posOffset.x) / size.x;
					double uy = (xyz[1] * scale.y + outputAttributes.posOffset.y) / size.y;
					double uz = (xyz[2] * scale.z + outputAttributes.posOffset.z) / size.z;

					int64_t ix = int64_t(std::min(dGridSize * ux, dGridSize - 1.0));
					int64_t iy = int64_t(std::min(dGridSize * uy, dGridSize - 1.0));
					int64_t iz = int64_t(std::min(dGridSize * uz, dGridSize - 1.0));

					int64_t index = ix + iy * gridSize + iz * gridSize * gridSize;

					stringstream ss;
					ss << "point to node lookup failed, no node found." << endl;
					ss << "point: " << formatNumber(x, 3) << ", " << formatNumber(y, 3) << ", " << formatNumber(z, 3) << endl;
					ss << "3d grid index: " << ix << ", " << iy << ", " << iz << endl;
					ss << "1d grid index: " << index << endl;


					logger::ERROR(ss.str());

					exit(123);
				}

				counts[nodeIndex]++;
			}

			// ALLOCATE BUCKETS
			vector<shared_ptr<Buffer>> buckets(nodes.size(), nullptr);
			for (int i = 0; i < nodes.size(); i++) {
				int64_t numPoints = counts[i];
				int64_t bytes = numPoints * bpp;
				buckets[i] = make_shared<Buffer>(bytes);
			}
			
			// ADD POINTS TO BUCKETS
			shared_ptr<Buffer> previousBucket = nullptr;
			int64_t previousNodeIndex = -1;
			for (int64_t i = 0; i < batchSize; i++) {
				int64_t pointOffset = i * bpp;

				auto index = toIndex(pointOffset);

				auto nodeIndex = grid[index];
				auto& node = nodes[nodeIndex];

				if (nodeIndex == previousNodeIndex) {
					previousBucket->write(&data[0] + pointOffset, bpp);
				} else {
					previousBucket = buckets[nodeIndex];
					previousNodeIndex = nodeIndex;
					previousBucket->write(&data[0] + pointOffset, bpp);
				}
			}

			state.pointsProcessed += batchSize;
			state.bytesProcessed += numBytes;
			state.duration = now() - tStart;

			auto tAddBuckets = now();
			addBuckets(chunkDir, buckets, options.compressChunks);

			// merge attribute metadata of this batch into global attribute metadata
			for (int i = 0; i < outputAttributesCopy.list.size(); i++) {
				Attribute& source = outputAttributesCopy.list[i];
				Attribute& target = outputAttributes.list[i];

				lock_guard<mutex> lock(mtx_attributes);
				target.min.x = std::min(target.min.x, source.min.x);
				target.min.y = std::min(target.min.y, source.min.y);
				target.min.z = std::min(target.min.z, source.min.z);

				target.max.x = std::max(target.max.x, source.max.x);
				target.max.y = std::max(target.max.y, source.max.y);
				target.max.z = std::max(target.max.z, source.max.z);

				// target.mask = target.mask | source.mask;
				
				for(int j = 0; j < target.histogram.size(); j++){
					target.histogram[j] = target.histogram[j] + source.histogram[j];
				}
			}


		};

		TaskPool<Task> pool(numChunkerThreads, processor);

		for (auto source: sources) {

			if (isChunkFile(source.path)) {
				for (ChunkBatch batch : getChunkBatches(source.path, outputAttributes.bytes)) {
					auto task = make_shared<Task>();
					task->maxBatchSize = batch.numPoints;
					task->batchSize = batch.numPoints;
					task->lut = &lut;
					task->firstPoint = 0;
					task->path = source.path;
					task->scale = outputAttributes.posScale;
					task->offset = outputAttributes.posOffset;
					task->min = min;
					task->max = max;
					task->chunkBatch = batch;

					pool.addTask(task);
				}

				continue;
			}

			laszip_POINTER laszip_reader;
			laszip_header* header;
			{
				laszip_BOOL request_reader = 1;
				laszip_BOOL is_compressed = iEndsWith(source.path, ".laz") ? 1 : 0;

				laszip_create(&laszip_reader);
				laszip_request_compatibility_mode(laszip_reader, request_reader);
				laszip_open_reader(laszip_reader, source.path.c_str(), &is_compressed);
				laszip_get_header_pointer(laszip_reader, &header);
			}

			int64_t numPoints = std::max(uint64_t(header->number_of_point_records), header->extended_number_of_point_records);
			int64_t pointsLeft = numPoints;
			int64_t maxBatchSize = 1'000'000;
			int64_t numRead = 0;

			vector<Source> tmpSources = { source };
			Attributes inputAttributes = computeOutputAttributes(tmpSources, {});

			while (pointsLeft > 0) {

				int64_t numToRead;
				if (pointsLeft < maxBatchSize) {
					numToRead = pointsLeft;
					pointsLeft = 0;
				} else {
					numToRead = maxBatchSize;
					pointsLeft = pointsLeft - maxBatchSize;
				}

				auto task = make_shared<Task>();
				task->maxBatchSize = maxBatchSize;
				task->batchSize = numToRead;
				task->lut = &lut;
				task->firstPoint = numRead;
				task->path = source.path;
				//task->scale = { header->x_scale_factor, header->y_scale_factor, header->z_scale_factor };
				task->scale = outputAttributes.posScale;
				task->offset = outputAttributes.posOffset;
				task->min = min;
				task->max = max;
				task->inputAttributes = inputAttributes;

				pool.addTask(task);

				numRead += numToRead;
			}

			laszip_close_reader(laszip_reader);
			laszip_destroy(laszip_reader);

		}

		pool.close();
		writer->join();

		delete writer;

		auto duration = now() - tStart;
		cout << "finished creating chunks in " << formatNumber(duration) << "s" << endl;
		cout << "=======================================" << endl;
	}

	void writeMetadata(string path, Vector3 min, Vector3 max, Attributes& attributes) {
		json js;

		js["min"] = { min.x, min.y, min.z };
		js["max"] = { max.x, max.y, max.z };

		js["attributes"] = {};
		for (auto attribute : attributes.list) {

			json jsAttribute;
			jsAttribute["name"] = attribute.name;
			jsAttribute["size"] = attribute.size;
			jsAttribute["numElements"] = attribute.numElements;
			jsAttribute["elementSize"] = attribute.elementSize;
			jsAttribute["description"] = attribute.description;
			jsAttribute["type"] = getAttributeTypename(attribute.type);

			if (attribute.numElements == 1) {
				jsAttribute["min"] = vector<double>{ attribute.min.x };
				jsAttribute["max"] = vector<double>{ attribute.max.x };
				jsAttribute["scale"] = vector<double>{ attribute.scale.x };
				jsAttribute["offset"] = vector<double>{ attribute.offset.x };
			} else if (attribute.numElements == 2) {
				jsAttribute["min"] = vector<double>{ attribute.min.x, attribute.min.y};
				jsAttribute["max"] = vector<double>{ attribute.max.x, attribute.max.y};
				jsAttribute["scale"] = vector<double>{ attribute.scale.x, attribute.scale.y};
				jsAttribute["offset"] = vector<double>{ attribute.offset.x, attribute.offset.y};
			} else if (attribute.numElements == 3) {
				jsAttribute["min"] = vector<double>{ attribute.min.x, attribute.min.y, attribute.min.z };
				jsAttribute["max"] = vector<double>{ attribute.max.x, attribute.max.y, attribute.max.z };
				jsAttribute["scale"] = vector<double>{ attribute.scale.x, attribute.scale.y, attribute.scale.z };
				jsAttribute["offset"] = vector<double>{ attribute.offset.x, attribute.offset.y, attribute.offset.z };
			}

			bool emptyHistogram = true;
			for(int i = 0; i < attribute.histogram.size(); i++){
				if(attribute.histogram[i] != 0){
					emptyHistogram = false;
				}
			}

			if(attribute.size == 1 && !emptyHistogram){
				json jsHistogram = attribute.histogram;

				jsAttribute["histogram"] = jsHistogram;
			}

			js["attributes"].push_back(jsAttribute);
		}

		js["scale"] = vector<double>({
			attributes.posScale.x, 
			attributes.posScale.y, 
			attributes.posScale.z});

		js["offset"] = vector<double>({
			attributes.posOffset.x,
			attributes.posOffset.y,
			attributes.posOffset.z });

		string content = js.dump(4);

		writeFile(path, content);
	}

	// 
	// XXX_high: variables of the higher/more detailed level of the pyramid that we're evaluating right now
	// XXX_low: one level lower than _high; the target of the "downsampling" operation
	// 
	NodeLUT createLUT(vector<atomic_int32_t>& grid, int64_t gridSize) {
		auto tStart = now();

		auto for_xyz = [](int64_t gridSize, function< void(int64_t, int64_t, int64_t)> callback) {

			for (int x = 0; x < gridSize; x++) {
			for (int y = 0; y < gridSize; y++) {
			for (int z = 0; z < gridSize; z++) {
				callback(x, y, z);
			}
			}
			}

		};

		// atomic vectors are cumbersome, convert the highest level into a regular integer vector first.
		vector<int64_t> grid_high;
		grid_high.reserve(grid.size());
		for (auto& value : grid) {
			grid_high.push_back(value);
		}
		
		int64_t level_max = int64_t(log2(gridSize));

		// - evaluate counting grid in "image pyramid" fashion
		// - merge smaller cells into larger ones
		// - unmergeable cells are resulting chunks; push them to "nodes" array.
		for (int64_t level_low = level_max - 1; level_low >= 0; level_low--) {

			int64_t level_high = level_low + 1;

			int64_t gridSize_high = pow(2, level_high);
			int64_t gridSize_low = pow(2, level_low);

			vector<int64_t> grid_low(gridSize_low * gridSize_low * gridSize_low, 0);
			// grid_high

			// loop through all cells of the lower detail target grid, and for each cell through the 8 enclosed cells of the higher level grid
			for_xyz(gridSize_low, [&grid_low,  &grid_high, gridSize_low, gridSize_high, level_low, level_high, level_max](int64_t x, int64_t y, int64_t z){

				int64_t index_low = x + y * gridSize_low + z * gridSize_low * gridSize_low;
				
				int64_t sum = 0;
				int64_t max = 0;
				bool unmergeable = false;

				// loop through the 8 enclosed cells of the higher detailed grid
				for (int64_t j = 0; j < 8; j++) {
					int64_t ox = (j & 0b100) >> 2;
					int64_t oy = (j & 0b010) >> 1;
					int64_t oz = (j & 0b001) >> 0;

					int64_t nx = 2 * x + ox;
					int64_t ny = 2 * y + oy;
					int64_t nz = 2 * z + oz;

					int64_t index_high = nx + ny * gridSize_high + nz * gridSize_high * gridSize_high;

					auto value = grid_high[index_high];

					if (value == -1) {
						unmergeable = true;
					} else {
						sum += value;
					}

					max = std::max(max, value);
				}
				

				if (unmergeable || sum > maxPointsPerChunk) {

					// finished chunks
					for (int64_t j = 0; j < 8; j++) {
						int64_t ox = (j & 0b100) >> 2;
						int64_t oy = (j & 0b010) >> 1;
						int64_t oz = (j & 0b001) >> 0;

						int64_t nx = 2 * x + ox;
						int64_t ny = 2 * y + oy;
						int64_t nz = 2 * z + oz;

						int64_t index_high = nx + ny * gridSize_high + nz * gridSize_high * gridSize_high;

						auto value = grid_high[index_high];


						if (value > 0) {
							string nodeID = toNodeID(level_high, gridSize_high, nx, ny, nz);

							Node node(nodeID, value);
							node.x = nx;
							node.y = ny;
							node.z = nz;
							node.size = pow(2, (level_max - level_high));

							nodes.push_back(node);
						}
					}

					// invalidate the field to show the parent that nothing can be merged with it
					grid_low[index_low] = -1;
				} else {
					grid_low[index_low] = sum;
				}

			});

			grid_high = grid_low;
		}

		// - create lookup table
		// - loop through nodes, add pointers to node/chunk for all enclosed cells in LUT.
		vector<int32_t> lut(gridSize* gridSize* gridSize, -1);
		for (int i = 0; i < nodes.size(); i++) {
			auto node = nodes[i];

			for_xyz(node.size, [node, &lut, gridSize, i](int64_t ox, int64_t oy, int64_t oz) {
				int64_t x = node.size * node.x + ox;
				int64_t y = node.size * node.y + oy;
				int64_t z = node.size * node.z + oz;
				int64_t index = x + y * gridSize + z * gridSize * gridSize;

				lut[index] = i;
			});
		}

		printElapsedTime("createLUT", tStart);

		return {gridSize, lut};
	}

	// Maps points of a chunk with the same xyz to one point, like indexer::buildHierarchy() does with
	// a node that can not be split. The chunk is kept unchanged if there are only few duplicates,
	// or if it is still larger than maxChunkBytes without them.
	// Returns true if duplicates were removed.
	bool removeDuplicates(string path, int64_t bpp) {

		// open addressing hash set of xyz. std::unordered_set allocates a node per point,
		// which made this check take 20 to 60 seconds for chunks with tens of millions of distinct points.
		struct Slot {
			int32_t X, Y, Z;
			int32_t used;
		};

		struct HashSet {
			vector<Slot> slots = vector<Slot>(1 << 16);
			int64_t size = 0;

			bool insert(int32_t X, int32_t Y, int32_t Z, uint64_t hash) {
				if (2 * (size + 1) > int64_t(slots.size())) {
					vector<Slot> old = std::move(slots);
					slots = vector<Slot>(old.size() * 2);
					size = 0;

					for (Slot& slot : old) {
						if (slot.used) {
							insert(slot.X, slot.Y, slot.Z, hashOf(slot.X, slot.Y, slot.Z));
						}
					}
				}

				uint64_t mask = slots.size() - 1;

				for (uint64_t i = hash & mask;; i = (i + 1) & mask) {
					Slot& slot = slots[i];

					if (!slot.used) {
						slot = {X, Y, Z, 1};
						size++;

						return true;
					} else if (slot.X == X && slot.Y == Y && slot.Z == Z) {
						return false;
					}
				}
			}

			static uint64_t hashOf(int32_t X, int32_t Y, int32_t Z) {
				uint64_t h = (uint64_t(uint32_t(X)) * 0x9E3779B97F4A7C15ull) ^ (uint64_t(uint32_t(Y)) * 0xC2B2AE3D27D4EB4Full) ^ (uint64_t(uint32_t(Z)) * 0x165667B19E3779F9ull);

				return h ^ (h >> 31);
			}
		};

		// each thread owns the points whose hash falls into its partition, so a point is
		// only compared with points of the same thread and the first one of each xyz is kept.
		int64_t numThreads = numChunkerThreads;
		vector<HashSet> sets(numThreads);

		string distinctPath = path + ".distinct";
		bool isCompressed = iEndsWith(path, ".br");
		vector<ChunkBatch> batches = getChunkBatches(path, bpp);
		int64_t numPoints = 0;
		for (ChunkBatch& batch : batches) {
			numPoints += batch.numPoints;
		}

		int64_t minDuplicates = maxPointsPerChunk / 2;
		int64_t numUniquePoints = 0;
		bool enoughDuplicates = true;

		{
			std::ofstream out(distinctPath, std::ios::binary);

			// batches are read ahead, and the distinct points are compressed, while the current batch is checked
			std::deque<std::future<vector<char>>> reading;
			std::deque<std::future<shared_ptr<Buffer>>> writing;
			int64_t numReadAhead = 8;

			auto read = [&](ChunkBatch batch) {
				vector<char> points(batch.numPoints * bpp);
				readChunkBatch(path, batch, bpp, reinterpret_cast<uint8_t*>(points.data()));

				return points;
			};

			auto writeUntilPendingBelow = [&](int64_t maxPending) {
				while (int64_t(writing.size()) >= maxPending) {
					auto buffer = writing.front().get();
					writing.pop_front();
					out.write(buffer->data_char, buffer->size);
				}
			};

			for (int64_t i = 0; i < int64_t(batches.size()); i++) {

				for (int64_t next = i + reading.size(); next < std::min(i + numReadAhead, int64_t(batches.size())); next++) {
					reading.push_back(std::async(std::launch::async, read, batches[next]));
				}

				vector<char> batch = reading.front().get();
				reading.pop_front();
				int64_t numInBatch = batches[i].numPoints;

				vector<uint8_t> isDistinct(numInBatch);
				vector<uint64_t> hashes(numInBatch);

				// hashes are computed once, then each thread inserts the points of its partition
				auto inParallel = [&](auto work) {
					vector<std::thread> threads;
					for (int64_t t = 0; t < numThreads; t++) {
						threads.emplace_back(work, t);
					}
					for (auto& thread : threads) {
						thread.join();
					}
				};

				inParallel([&](int64_t t) {
					for (int64_t i = t * numInBatch / numThreads; i < (t + 1) * numInBatch / numThreads; i++) {
						int32_t XYZ[3];
						memcpy(XYZ, batch.data() + i * bpp, sizeof(XYZ));
						hashes[i] = HashSet::hashOf(XYZ[0], XYZ[1], XYZ[2]);
					}
				});

				inParallel([&](int64_t t) {
					for (int64_t i = 0; i < numInBatch; i++) {
						if ((hashes[i] >> 40) % numThreads == t) {
							int32_t XYZ[3];
							memcpy(XYZ, batch.data() + i * bpp, sizeof(XYZ));
							isDistinct[i] = sets[t].insert(XYZ[0], XYZ[1], XYZ[2], hashes[i]);
						}
					}
				});

				int64_t numDistinct = std::count(isDistinct.begin(), isDistinct.end(), 1);

				if (numDistinct > 0) {
					auto distinct = make_shared<Buffer>(numDistinct * bpp);
					for (int64_t i = 0; i < numInBatch; i++) {
						if (isDistinct[i]) {
							distinct->write(batch.data() + i * bpp, bpp);
						}
					}

					writing.push_back(std::async(std::launch::async, [distinct, isCompressed]() {
						return isCompressed ? compressBatch(distinct) : distinct;
					}));
					writeUntilPendingBelow(numReadAhead);
				}

				numUniquePoints += numDistinct;

				// stop early if the remaining points can not add enough duplicates, or if the chunk
				// would still be larger than maxChunkBytes without them, it is split then anyway.
				bool fewDuplicates = numPoints - numUniquePoints < minDuplicates;
				bool stillTooLarge = numUniquePoints * bpp > maxChunkBytes;
				if (fewDuplicates || stillTooLarge) {
					enoughDuplicates = false;

					break;
				}
			}

			writeUntilPendingBelow(1);
			out.close();

			// don't replace the chunk with an incomplete one, e.g. if the disk is full
			if (enoughDuplicates && !out) {
				logger::ERROR("failed to write " + distinctPath);
				exit(123);
			}
		}

		if (!enoughDuplicates) {
			fs::remove(distinctPath);

			return false;
		}

		stringstream msg;
		msg << "Too many duplicate points were encountered in chunk " << path << ". #points: " << numPoints;
		msg << ", #unique points: " << numUniquePoints << endl;
		msg << "Duplicates inside chunk will be dropped! ";
		logger::WARN(msg.str());

		fs::rename(distinctPath, path);

		return true;
	}

	// Splits chunks larger than maxChunkBytes (uncompressed) by running the count and distribute passes on them.
	// The chunks of chunk <id> are created in <chunkDir>/<id>/ and then moved to <chunkDir>,
	// e.g. r00000 of r062665467 becomes r06266546700000.
	// Expects that a chunk larger than maxChunkBytes has more than maxPointsPerChunk points, i.e. up to 150 bytes per point.
	void splitLargeChunks(Options& options, string chunkDir, Vector3 min, Vector3 max, State& state, Attributes& outputAttributes, Monitor* monitor) {

		int64_t bpp = outputAttributes.bytes;
		double cubeSize = (max - min).max();
		string extension = options.compressChunks ? ".br" : ".bin";

		// <nodes> holds the chunks of the last distribute pass
		vector<string> largeChunks;
		auto addLargeChunks = [&](string parentID) {
			for (auto& node : nodes) {
				if (node.numPoints * bpp > maxChunkBytes) {
					largeChunks.push_back(parentID + node.id.substr(1));
				}
			}
		};

		addLargeChunks("r");

		while (!largeChunks.empty()) {
			string id = largeChunks.back();
			largeChunks.pop_back();

			string path = chunkDir + "/" + id + extension;

			logger::INFO("splitting chunk " + id + ", file size: " + formatNumber(fs::file_size(path)) + " bytes");

			// points with the same xyz can not be split, map them to one point first.
			// The chunk is only split if it is still too large without them.
			if (removeDuplicates(path, bpp)) {
				continue;
			}

			// bounding box of the chunk, the same way indexer::getChunks() computes it
			BoundingBox box(min, min + cubeSize);
			for (int i = 1; i < id.size(); i++) {
				box = childBoundingBoxOf(box.min, box.max, id[i] - '0');
			}

			Source source;
			source.path = path;
			vector<Source> chunkSources = { source };

			nodes.clear();
			auto grid = countPointsInCells(chunkSources, box.min, box.max, gridSize, state, outputAttributes, monitor);
			auto lut = createLUT(grid, gridSize);

			string subChunkDir = chunkDir + "/" + id;
			fs::create_directories(subChunkDir);

			distributePoints(options, chunkSources, box.min, box.max, subChunkDir, lut, state, outputAttributes, monitor);

			fs::remove(path);

			for (auto& node : nodes) {
				fs::rename(subChunkDir + "/" + node.id + extension, chunkDir + "/" + id + node.id.substr(1) + extension);
			}

			fs::remove(subChunkDir);

			addLargeChunks(id);
		}
	}

	void doChunking(
		Options& options,
		vector<Source> sources, 
		string targetDir, 
		Vector3 min, Vector3 max, 
		State& state, 
		Attributes outputAttributes, 
		Monitor* monitor
	) {

		auto tStart = now();

		int64_t tmp = state.pointsTotal / 20;
		maxPointsPerChunk = std::min(tmp, int64_t(10'000'000));
		// cout << "maxPointsPerChunk: " << maxPointsPerChunk << endl;

		if (state.pointsTotal < 100'000'000) {
			gridSize = 128;
		}else if(state.pointsTotal < 500'000'000){
			gridSize = 256;
		} else {
			gridSize = 512;
		}

		state.currentPass = 1;

		{ // prepare/clean target directories
			string dir = targetDir + "/chunks";
			fs::create_directories(dir);

			for (const auto& entry : std::filesystem::directory_iterator(dir)) {
				// remove_all, a run that was stopped while splitting leaves a directory
				std::filesystem::remove_all(entry);
			}
		}

		// COUNT
		auto grid = countPointsInCells(sources, min, max, gridSize, state, outputAttributes, monitor);

		{ // DISTIRBUTE
			auto tStartDistribute = now();

			auto lut = createLUT(grid, gridSize);

			state.currentPass = 2;
			distributePoints(options, sources, min, max, targetDir + "/chunks", lut, state, outputAttributes, monitor);

			{
				double duration = now() - tStartDistribute;
				state.values["duration(chunking-distribute)"] = formatNumber(duration, 3);
			}
		}

		{ // SPLIT
			auto tStartSplit = now();
			// splitLargeChunks() counts again, keep the duration of counting the input
			string durationCount = state.values["duration(chunking-count)"];

			splitLargeChunks(options, targetDir + "/chunks", min, max, state, outputAttributes, monitor);

			state.values["duration(chunking-count)"] = durationCount;
			state.values["duration(chunking-split)"] = formatNumber(now() - tStartSplit, 3);
		}
		

		string metadataPath = targetDir + "/chunks/metadata.json";
		double cubeSize = (max - min).max();
		Vector3 size = { cubeSize, cubeSize, cubeSize };
		max = min + cubeSize;

		writeMetadata(metadataPath, min, max, outputAttributes);

		double duration = now() - tStart;
		state.values["duration(chunking-total)"] = formatNumber(duration, 3);

	}


}