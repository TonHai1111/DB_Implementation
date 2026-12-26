# Builds the PLI+/LDI test driver. Linux only (the driver drops the page cache
# through /proc and links against libpq and libpqxx).
#
#   make            build build/pliplus_test
#   make clean      remove build/
#
# Every variable below can be overridden on the command line, for example
#   make CXXFLAGS="-std=c++11 -O2" PG_LIBDIR=/usr/lib/postgresql/9.6/lib

SRC_DIR   := src
TEST_DIR  := tests
BUILD_DIR := build
TARGET    := $(BUILD_DIR)/pliplus_test

SOURCES := $(shell find $(SRC_DIR) $(TEST_DIR) -name '*.cc' -o -name '*.cpp' -o -name '*.c')

# make's built-in default for CXX is c++; the experiments were built with g++.
ifeq ($(origin CXX),default)
CXX := g++
endif
CXXFLAGS ?= -std=c++11
CPPFLAGS += -I$(SRC_DIR)

# Location of libpq; taken from pg_config when it is installed.
PG_LIBDIR ?= $(shell pg_config --libdir 2>/dev/null)
LDFLAGS   += $(if $(PG_LIBDIR),-L$(PG_LIBDIR))
LDLIBS    += -pthread -lpqxx -lpq

.PHONY: all clean

all: $(TARGET)

$(TARGET): $(SOURCES)
	@mkdir -p $(BUILD_DIR)
	$(CXX) $(CXXFLAGS) $(CPPFLAGS) -o $@ $^ $(LDFLAGS) $(LDLIBS)

clean:
	rm -rf $(BUILD_DIR)
