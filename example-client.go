package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

func main() {
	// Example usage queries
	queries := []string{
		"SELECT COUNT(*) as total_users FROM users",
		"SELECT * FROM users WHERE created_at > '2023-01-01' LIMIT 10",
		"SELECT status, COUNT(*) as count FROM orders GROUP BY status",
		"SELECT u.name, COUNT(o.id) as order_count FROM users u LEFT JOIN orders o ON u.id = o.user_id GROUP BY u.id",
	}

	for _, query := range queries {
		fmt.Printf("\n=== Executing: %s ===\n", query)
		
		reqBody, _ := json.Marshal(map[string]string{"sql": query})
		
		resp, err := http.Post("http://localhost:8080/query", "application/json", bytes.NewBuffer(reqBody))
		if err != nil {
			fmt.Printf("Error: %v\n", err)
			continue
		}
		
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		
		var result map[string]interface{}
		json.Unmarshal(body, &result)
		
		prettyJSON, _ := json.MarshalIndent(result, "", "  ")
		fmt.Printf("%s\n", prettyJSON)
	}
}
