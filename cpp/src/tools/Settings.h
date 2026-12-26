#ifndef Settings_h
#define Settings_h

#include <cstdlib>
#include <string>

//Run-time settings that used to be hardcoded in the sources.
//Each one keeps its old value as the default and can be overridden through the environment variable named next to it.
namespace Settings
{
	inline std::string envOr(const char* name, const std::string& fallback)
	{
		const char* value = std::getenv(name);
		return (value != 0 && *value != '\0') ? std::string(value) : fallback;
	}

	//PLI_PG_CONNINFO: libpq connection string of the PostgreSQL database the test driver loads data from.
	//It holds no user or password: libpq takes those from PGUSER, PGPASSWORD or ~/.pgpass.
	inline std::string pgConnInfo()
	{
		return envOr("PLI_PG_CONNINFO", "dbname=nyc-taxi-data");
	}

	//PLI_DB_NAME: name of the PLI database (the folder "<name>-PLI" is created in the working directory).
	inline std::string databaseName()
	{
		return envOr("PLI_DB_NAME", "taxi146");
	}

	//PLI_HISTORY_BUCKETS: bucket list used for the historical initialization of a new IB+-Tree.
	inline std::string historyBucketsFile()
	{
		return envOr("PLI_HISTORY_BUCKETS", "./listBuckets_sorted_2.txt");
	}
}

#endif
