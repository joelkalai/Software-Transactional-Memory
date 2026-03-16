// This file contains declarations for the main StmInterface class. You will
// need to add declarations to this file as you develop your StmInterface.

#ifndef STMINTERFACE_HPP
#define STMINTERFACE_HPP

#include <chrono>

#include "IO.hpp"
#include <array>
#include <atomic>
#include <mutex>
#include <algorithm>
#include <unordered_map>

inline std::atomic<uint64_t> g_ts(0);

struct memoryIdx{
	std::atomic<uint32_t> value;
	std::mutex m;
	std::atomic<uint32_t> version;
};

struct Transaction {
	std::vector<StmCommand> commands;
	std::unordered_map<uint32_t, std::pair<uint32_t, uint32_t>> readset;
	std::unordered_map<uint32_t, uint32_t> writes;
};

class StmInterface
{
public:
	explicit StmInterface() {}

	void Accept(ClientConnection conn);

private:
	void ConnectionThread(ClientConnection conn);
	std::array<memoryIdx, MEMORY_CAPACITY> memory{}; 
};

inline std::chrono::microseconds::rep GetCurrentTimestamp() noexcept
{
	return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

#endif