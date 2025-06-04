package main

import (
	"database/sql"
	"fmt"
	"log"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/lib/pq/listen"
	"github.com/jackc/pgproto3/v2"
)

type Gateway struct {
	dbPaths    []string
	maxWorkers int
}

type QueryResult struct {
	Columns []string
	Rows    [][]interface{}
	Stats   QueryStats
}

type QueryStats struct {
	DatabasesQueried int
	ExecutionTime    time.Duration
	RowsReturned     int
}

func NewGateway(dbDir string, maxWorkers int) (*Gateway, error) {
	paths, err := filepath.Glob(filepath.Join(dbDir, "*.db"))
	if err != nil {
		return nil, fmt.Errorf("failed to scan database directory: %w", err)
	}

	return &Gateway{
		dbPaths:    paths,
		maxWorkers: maxWorkers,
	}, nil
}

func (g *Gateway) ExecuteQuery(query string) (*QueryResult, error) {
	// Enforce read-only operations
	if !g.isReadOnlyQuery(query) {
		return nil, fmt.Errorf("write operations not supported")
	}

	start := time.Now()

	// Channel to collect results from all databases
	type dbResult struct {
		columns []string
		rows    [][]interface{}
		err     error
	}

	resultChan := make(chan dbResult, len(g.dbPaths))
	semaphore := make(chan struct{}, g.maxWorkers)

	var wg sync.WaitGroup

	// Execute query against all databases in parallel
	for _, dbPath := range g.dbPaths {
		wg.Add(1)
		go func(path string) {
			defer wg.Done()
			
			// Acquire semaphore
			semaphore <- struct{}{}
			defer func() { <-semaphore }()

			columns, rows, err := g.queryDatabase(path, query)
			resultChan <- dbResult{
				columns: columns,
				rows:    rows,
				err:     err,
			}
		}(dbPath)
	}

	// Close result channel when all goroutines complete
	go func() {
		wg.Wait()
		close(resultChan)
	}()

	// Collect and merge results
	var allColumns []string
	var allRows [][]interface{}
	dbCount := 0

	for result := range resultChan {
		if result.err != nil {
			log.Printf("Database query error: %v", result.err)
			continue
		}

		dbCount++
		
		// Use columns from first successful result
		if allColumns == nil {
			allColumns = result.columns
		}

		// Append all rows
		allRows = append(allRows, result.rows...)
	}

	return &QueryResult{
		Columns: allColumns,
		Rows:    allRows,
		Stats: QueryStats{
			DatabasesQueried: dbCount,
			ExecutionTime:    time.Since(start),
			RowsReturned:     len(allRows),
		},
	}, nil
}

func (g *Gateway) isReadOnlyQuery(query string) bool {
	q := strings.ToUpper(strings.TrimSpace(query))
	writeOperations := []string{"INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER", "REPLACE"}
	
	for _, op := range writeOperations {
		if strings.HasPrefix(q, op) {
			return false
		}
	}
	return true
}

func (g *Gateway) queryDatabase(dbPath, query string) ([]string, [][]interface{}, error) {
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to open %s: %w", dbPath, err)
	}
	defer db.Close()

	rows, err := db.Query(query)
	if err != nil {
		return nil, nil, fmt.Errorf("query failed on %s: %w", dbPath, err)
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get columns: %w", err)
	}

	var result [][]interface{}

	for rows.Next() {
		// Create slice to hold column values
		values := make([]interface{}, len(columns))
		valuePointers := make([]interface{}, len(columns))
		for i := range values {
			valuePointers[i] = &values[i]
		}

		if err := rows.Scan(valuePointers...); err != nil {
			return nil, nil, fmt.Errorf("failed to scan row: %w", err)
		}

		result = append(result, values)
	}

	return columns, result, nil
}

func (g *Gateway) handleConnection(conn net.Conn) {
	defer conn.Close()

	backend := pgproto3.NewBackend(conn, conn)

	// Handle startup
	startupMessage, err := backend.ReceiveStartupMessage()
	if err != nil {
		log.Printf("Error receiving startup message: %v", err)
		return
	}

	switch startupMessage.(type) {
	case *pgproto3.StartupMessage:
		// Send authentication OK
		backend.Send(&pgproto3.AuthenticationOk{})
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		backend.Flush()
	case *pgproto3.SSLRequest:
		// Reject SSL for simplicity
		conn.Write([]byte{'N'})
		g.handleConnection(conn) // Restart without SSL
		return
	default:
		log.Printf("Unknown startup message: %T", startupMessage)
		return
	}

	// Handle queries
	for {
		msg, err := backend.Receive()
		if err != nil {
			log.Printf("Error receiving message: %v", err)
			return
		}

		switch m := msg.(type) {
		case *pgproto3.Query:
			g.handleQuery(backend, m.String)
		case *pgproto3.Terminate:
			return
		default:
			log.Printf("Unsupported message: %T", msg)
		}
	}
}

func (g *Gateway) handleQuery(backend *pgproto3.Backend, query string) {
	result, err := g.ExecuteQuery(query)
	if err != nil {
		backend.Send(&pgproto3.ErrorResponse{
			Severity: "ERROR",
			Code:     "42000",
			Message:  err.Error(),
		})
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		backend.Flush()
		return
	}

	// Send row description
	fields := make([]pgproto3.FieldDescription, len(result.Columns))
	for i, col := range result.Columns {
		fields[i] = pgproto3.FieldDescription{
			Name:     []byte(col),
			DataType: 25, // TEXT type
		}
	}
	backend.Send(&pgproto3.RowDescription{Fields: fields})

	// Send data rows
	for _, row := range result.Rows {
		values := make([][]byte, len(row))
		for i, val := range row {
			if val != nil {
				values[i] = []byte(fmt.Sprintf("%v", val))
			}
		}
		backend.Send(&pgproto3.DataRow{Values: values})
	}

	// Send command complete
	backend.Send(&pgproto3.CommandComplete{CommandTag: []byte(fmt.Sprintf("SELECT %d", result.Stats.RowsReturned))})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	backend.Flush()
}

func main() {
	dbDir := "./databases"
	maxWorkers := 1000

	gateway, err := NewGateway(dbDir, maxWorkers)
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("SQLite Federation Gateway started")
	log.Printf("Found %d databases", len(gateway.dbPaths))
	log.Printf("Max parallel workers: %d", maxWorkers)

	listener, err := net.Listen("tcp", ":5432")
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()

	fmt.Println("PostgreSQL-compatible gateway running on :5432")
	fmt.Println("Connect with: psql -h localhost -p 5432 -d federation")

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("Error accepting connection: %v", err)
			continue
		}
		go gateway.handleConnection(conn)
	}
}
