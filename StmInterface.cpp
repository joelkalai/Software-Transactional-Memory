#include "StmInterface.hpp"

#include <iostream>
#include <thread>
#include <set>

void StmInterface::Accept(ClientConnection connection)
{
	auto connectionThread = std::thread(&StmInterface::ConnectionThread, this, std::move(connection));
	connectionThread.detach();
}

void StmInterface::ConnectionThread(ClientConnection connection)
{
	Transaction currtxn;
	while(true)
	{
		StmCommand input {};
		switch(connection.ReadInput(input))
		{
			case ReadResult::ERROR: SyncCerr {} << "Error reading input" << std::endl;
			case ReadResult::END_OF_FILE: return;
			case ReadResult::SUCCESS: break;
		}

		// Functions for printing output actions in the prescribed format are
		// provided in the Output class:
		switch(input.type)
		{
			case StmCommandType::START:{
				currtxn.commands.clear();
				currtxn.readset.clear();
				currtxn.writes.clear();
				break;
			}				
			case StmCommandType::COMMIT:{
				bool commit_success = false;
				while (!commit_success){
					std::vector<uint32_t> lockOrder;
					lockOrder.reserve(currtxn.readset.size() + currtxn.writes.size());
					for (auto& [addr, _] : currtxn.readset)  lockOrder.push_back(addr);
					for (auto& [addr, _] : currtxn.writes) {
						if (!currtxn.readset.count(addr))// if address not in already
							lockOrder.push_back(addr);
					}
					std::sort(lockOrder.begin(), lockOrder.end());
					//Acquire all locks
					std::vector<std::unique_lock<std::mutex>> locks;
					locks.reserve(lockOrder.size());
					for (uint32_t addr : lockOrder) {
						locks.emplace_back(memory[addr].m);
					}
					//validate with locks held
					bool validation = true;
					for (auto & [addr, version] : currtxn.readset){
						//check version
						if (memory[addr].version.load(std::memory_order_acquire) != version.first){
							validation = false;
							break;
						}
					}
					if (!validation) {
						// Validation failed release locks and reset
						locks.clear();
						currtxn.readset.clear();
						currtxn.writes.clear();
						//currtxn.rv = g_ts.load(std::memory_order_acquire);
						for (auto& cmd : currtxn.commands) {
							if (cmd.type == StmCommandType::READ) {
								auto it = currtxn.writes.find(cmd.address);
								auto r = currtxn.readset.find(cmd.address);
								if (it != currtxn.writes.end()) {
									// I should read from shared dataset 
									//read after write
									cmd.value = it->second;
									
								} else if (r != currtxn.readset.end()) {
									cmd.value = currtxn.readset[cmd.address].second;
								} else {
									// I should read from shared dataset 
									uint32_t v1, v2, val;
									do {
										v1 = memory[cmd.address].version.load(std::memory_order_acquire);
										val = memory[cmd.address].value.load(std::memory_order_acquire);
										v2 = memory[cmd.address].version.load(std::memory_order_acquire);
									} while (v1 != v2);
									currtxn.readset[cmd.address].first = v1;
									currtxn.readset[cmd.address].second = val;
									cmd.value = val;
								}
								//readset (memory address, [version, value])
							} else if (cmd.type == StmCommandType::WRITE) {
								currtxn.writes[cmd.address] = cmd.value;
							}
						}
						continue; // retry
					}
					// validation passed
					uint64_t ts = g_ts.fetch_add(1, std::memory_order_acq_rel);
					for (auto& [addr, val] : currtxn.writes) {
						//memory[addr].version.fetch_add(1, std::memory_order_release); 
						// on odd means you are writing
						memory[addr].value.store(val, std::memory_order_release);
						memory[addr].version.fetch_add(1, std::memory_order_release);
						//on even means no update going on safe to read
					}

					Output::PrintOutput(input.transactionId, currtxn.commands, ts);
					currtxn.commands.clear();
					currtxn.readset.clear();
					currtxn.writes.clear();
					commit_success = true;
				}
				
				break;				
			}
				
			case StmCommandType::READ: {
				auto it = currtxn.writes.find(input.address);
				auto r = currtxn.readset.find(input.address);
				if (it != currtxn.writes.end()) {
					// I should read from shared dataset 
					//read after write
					input.value = it->second;
					
				} else if (r != currtxn.readset.end()) {
					// already read from shared state previously
					input.value = currtxn.readset[input.address].second;
				} else {
					// I should read from shared dataset 
					uint32_t v1, v2, val;
					do {
						v1 = memory[input.address].version.load(std::memory_order_acquire);
						val = memory[input.address].value.load(std::memory_order_acquire);
						v2 = memory[input.address].version.load(std::memory_order_acquire);
					} while (v1 != v2);
					currtxn.readset[input.address].first = v1;
					currtxn.readset[input.address].second = val;
					input.value = val;
				}
				//readset (memory address, [version, value])
				currtxn.commands.push_back(input);
				break;
			}
			
			case StmCommandType::WRITE:{
				currtxn.writes[input.address] = input.value;
				currtxn.commands.push_back(input);
				break;
			}
				
			default: {
				SyncCerr {}
				    << "Got command: " << static_cast<char>(input.type) << " " << input.transactionId
					<< ", Address: " << input.address
					<< ", value: " << input.value << std::endl;

				// Remember to take timestamp at the appropriate time, or compute
				// an appropriate timestamp!
				auto outputTime = GetCurrentTimestamp();

				// Check the parameter names in IO.hpp.
				Output::CommitTransaction(input.transactionId, {input}, outputTime);
				break;
			}
		}
	}
}