// This file contains I/O functions.
// There should be no need to modify this file.

#include "IO.hpp"

#include <fcntl.h>
#include <unistd.h>

ClientConnection& ClientConnection::operator=(ClientConnection&& other)
{
	if(&other == this)
		return *this;

	this->FreeHandle();
	_handle = std::exchange(other._handle, -1);

	return *this;
}

ReadResult ClientConnection::ReadInput(StmCommand& readInto)
{
	switch(read(_handle, &readInto, sizeof(StmCommand)))
	{
		case 0:
			return ReadResult::END_OF_FILE;

		case sizeof(StmCommand):
			return ReadResult::SUCCESS;

		default:
			return ReadResult::ERROR;
	}
}

void ClientConnection::FreeHandle()
{
	if(_handle != -1)
	{
		close(_handle);
		_handle = -1;
	}
}

// out of line definitions for the mutexes in SyncCerr/SyncCout
std::mutex SyncCerr::mut;
std::mutex SyncCout::mut;
