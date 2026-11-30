#include "duckdb.hpp"
#include <iostream>
#include <stdexcept>
using namespace duckdb;
int main() {
 DuckDB db(nullptr); Connection con(db);
 for (auto sql : {"CREATE TABLE t(id INTEGER PRIMARY KEY, u INTEGER UNIQUE)",
                  "INSERT INTO t VALUES (1, 10)",
                  "INSERT INTO t VALUES (2, NULL), (3, NULL) ON CONFLICT DO NOTHING"}) {
  auto r=con.Query(sql); if(r->HasError()) throw std::runtime_error(r->GetError());
 }
 auto r=con.Query("SELECT count(*) FROM t WHERE u IS NULL");
 if(r->HasError()) throw std::runtime_error(r->GetError());
 std::cout << "null_rows=" << r->GetValue(0,0).GetValue<int64_t>() << '\n';
}
