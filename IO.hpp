// This file contains definitions used by the provided I/O code.
// There should be no need to modify this file.

#pragma once

#include <cassert>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <utility>
#include <vector>

const size_t MEMORY_CAPACITY = 256;
const size_t MAX_READ_WRITE_COUNT = 32;


enum class StmCommandType : uint8_t
{
	START = 'S',
	COMMIT = 'C',
	READ = 'R',
	WRITE = 'W'
};

struct StmCommand
{
	uint32_t transactionId;
	uint32_t address;
    uint32_t value;
    StmCommandType type;

	explicit StmCommand() {}

    explicit StmCommand(uint32_t id, uint32_t addr, uint32_t val, StmCommandType type)
		: transactionId(id)
		, address(addr)
		, value(val)
		, type(type) {}
};

enum class ReadResult : uint8_t
{
	SUCCESS = 0,
	END_OF_FILE = 1,
	ERROR = 2
};

class ClientConnection
{
public:
	explicit ClientConnection(int handle) : _handle(handle) { }

	ClientConnection(ClientConnection&& other) noexcept
		: _handle(std::exchange(other._handle, -1)) { }

	~ClientConnection() { this->FreeHandle(); }

	ClientConnection& operator=(ClientConnection&& other);

	ClientConnection(const ClientConnection&) = delete;

	ClientConnection& operator=(const ClientConnection&) = delete;

	ReadResult ReadInput(StmCommand& readInto);

private:
	int _handle;

	void FreeHandle();
};

// An implementation of std::osyncstream{std::cout}
// std::osyncstream would work but badly supported right now
struct SyncCout
{
	static std::mutex mut;
	std::scoped_lock<std::mutex> lock { SyncCout::mut };

	template <typename T>
	friend const SyncCout& operator<<(const SyncCout& s, T&& v)
	{
		std::cout << std::forward<T>(v);
		return s;
	}

	friend const SyncCout& operator<<(const SyncCout& s, std::ostream& (*f)(std::ostream&) )
	{
		std::cout << f;
		return s;
	}
};

// An implementation of std::osyncstream{std::cerr}
// std::osyncstream would work but badly supported right now
struct SyncCerr
{
	static std::mutex mut;
	std::scoped_lock<std::mutex> lock { SyncCerr::mut };

	template <typename T>
	friend const SyncCerr& operator<<(const SyncCerr& s, T&& v)
	{
		std::cerr << std::forward<T>(v);
		return s;
	}

	friend const SyncCerr& operator<<(const SyncCerr& s, std::ostream& (*f)(std::ostream&) )
	{
		std::cerr << f;
		return s;
	}
};

class Output
{
public:
	inline static void PrintOutput(uint32_t transactionId,
								   std::vector<StmCommand> commands,
								   intmax_t outputTimes)
	{
		uint32_t count = commands.size();

		SyncCout out;
		out << "! id: " << transactionId
			<< " timestamp: " << outputTimes
			<< " count: " << count << std::endl;

		for (uint32_t i = 0; i < count; i++) {
			out << static_cast<char>(commands[i].type) << " @ "
				<< commands[i].address << " -> "
				<< commands[i].value << std::endl;
		}
	}

	inline static void CommitTransaction(uint32_t transactionId,
										 std::vector<StmCommand> commands,
										 intmax_t outputTimes)
	{
		assert(commands.size() <= MAX_READ_WRITE_COUNT);
		PrintOutput(transactionId, std::move(commands), outputTimes);
	}
};