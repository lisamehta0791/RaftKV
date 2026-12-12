// Demo: run "save", then "load" as a separate run to show the data survived.
package main

import (
	"fmt"
	"os"

	"raftkv/internal/storage"
	"raftkv/internal/types"
)

func main() {
	if len(os.Args) != 2 || (os.Args[1] != "save" && os.Args[1] != "load") {
		fmt.Println("usage: go run ./cmd/demo save|load")
		os.Exit(2)
	}
	s, err := storage.Open("demo-data")
	check(err)
	defer s.Close()

	if os.Args[1] == "save" {
		old, err := s.ReadAll()
		check(err)
		if len(old) > 0 {
			fmt.Println("Already saved. Delete the demo-data folder to start again.")
			return
		}
		check(s.PersistMetadata(types.Metadata{CurrentTerm: 1, HasVotedFor: true, VotedFor: 2}))
		check(s.AppendRecords([]types.LogEntry{
			{Index: 1, Term: 1, Command: types.Command{Op: types.OpPut, Key: "name", Value: []byte("Lisa")}},
			{Index: 2, Term: 1, Command: types.Command{Op: types.OpPut, Key: "city", Value: []byte("Chennai")}},
		}))
		fmt.Println("Saved term 1, vote for node 2, and 2 log entries.")
		return
	}

	m, present, err := s.LoadMetadata()
	check(err)
	if !present {
		fmt.Println("Nothing saved yet.")
		return
	}
	fmt.Printf("Term %d, voted for node %d\n", m.CurrentTerm, m.VotedFor)
	entries, err := s.ReadAll()
	check(err)
	for _, e := range entries {
		fmt.Printf("%d: PUT %s %s\n", e.Index, e.Command.Key, e.Command.Value)
	}
}

func check(err error) {
	if err != nil {
		fmt.Println("error:", err)
		os.Exit(1)
	}
}
