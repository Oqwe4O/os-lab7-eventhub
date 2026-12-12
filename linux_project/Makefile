CXX ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -pthread
BIN = bin

all: $(BIN)/broker $(BIN)/archive $(BIN)/client

$(BIN):
	mkdir -p $(BIN)

$(BIN)/common.o: common.cpp common.h | $(BIN)
	$(CXX) $(CXXFLAGS) -c common.cpp -o $@

$(BIN)/broker: broker.cpp $(BIN)/common.o
	$(CXX) $(CXXFLAGS) broker.cpp $(BIN)/common.o -o $@

$(BIN)/archive: archive.cpp $(BIN)/common.o
	$(CXX) $(CXXFLAGS) archive.cpp $(BIN)/common.o -o $@

$(BIN)/client: client.cpp $(BIN)/common.o
	$(CXX) $(CXXFLAGS) client.cpp $(BIN)/common.o -o $@

clean:
	rm -rf $(BIN)

.PHONY: all clean
