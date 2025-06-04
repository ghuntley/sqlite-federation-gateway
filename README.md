# SQLite Federation Gateway

A PostgreSQL-compatible proxy that executes SQL queries across thousands of SQLite databases in parallel. Appears as a single database to any SQL client.

## Architecture

- **PostgreSQL Wire Protocol**: Compatible with any PostgreSQL client
- **Read-Only Enforcement**: Blocks INSERT/UPDATE/DELETE operations
- **Parallel Execution**: Queries run against all SQLite files simultaneously
- **Unified Results**: All rows returned as single result set

## Usage

```bash
# Start gateway (looks for *.db files in ./databases/)
go run main.go

# Connect with any PostgreSQL client
psql -h localhost -p 5432 -d federation

# Or use any SQL tool (DBeaver, pgAdmin, etc.)
```

## Example Queries

```sql
-- Get total users across all tenant databases
SELECT COUNT(*) as total_users FROM users;

-- Get recent orders with joins
SELECT u.name, o.total 
FROM users u 
JOIN orders o ON u.id = o.user_id 
WHERE o.created_at > '2024-01-01';

-- Aggregate data across tenants
SELECT status, COUNT(*) as count 
FROM orders 
GROUP BY status;
```

## Security

- **Read-only operations only** - Write operations return errors
- **No authentication** - Suitable for internal networks only
- **Query validation** - Prevents dangerous operations

## Configuration

- `maxWorkers`: Parallel database connections (default: 1000)
- `dbDir`: Directory containing SQLite files (default: "./databases")
- Port: 5432 (standard PostgreSQL port)

## Client Compatibility

Works with any PostgreSQL-compatible client:
- `psql` command line
- DBeaver, pgAdmin, DataGrip
- Programming language drivers (Go, Python, Node.js, etc.)
