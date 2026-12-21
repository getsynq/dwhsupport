package redshift

import (
	"context"
	"fmt"
	"time"

	"github.com/getsynq/dwhsupport/scrapper"
)

// TestTableChangeHistoryListsTheWritesToTheTable writes to one table, reads it and writes to a
// second table. The change history of the first table holds only its own writes.
func (s *RedshiftQueryLogsSuite) TestTableChangeHistoryListsTheWritesToTheTable() {
	ctx := context.Background()
	from := time.Now().Add(-time.Minute)
	suffix := time.Now().UnixNano()
	target := fmt.Sprintf("change_probe_%d", suffix)
	other := fmt.Sprintf("change_probe_other_%d", suffix)

	s.run(fmt.Sprintf("CREATE TABLE public.%s (id INT, name VARCHAR(10))", target))
	s.T().Cleanup(func() { s.run(fmt.Sprintf("DROP TABLE IF EXISTS public.%s", target)) })
	s.run(fmt.Sprintf("CREATE TABLE public.%s (id INT)", other))
	s.T().Cleanup(func() { s.run(fmt.Sprintf("DROP TABLE IF EXISTS public.%s", other)) })

	s.run(fmt.Sprintf("INSERT INTO public.%s VALUES (1, 'a'), (2, 'b')", target))
	s.run(fmt.Sprintf("UPDATE public.%s SET name = 'c' WHERE id = 1", target))
	s.run(fmt.Sprintf("DELETE FROM public.%s WHERE id = 2", target))
	s.run(fmt.Sprintf("INSERT INTO public.%s SELECT id FROM public.%s", other, target))

	var database string
	s.Require().NoError(s.scrapper.Executor().GetDb().Get(&database, "SELECT current_database()"))
	fqn := scrapper.DwhFqn{DatabaseName: database, SchemaName: "public", ObjectName: target}

	var events []*scrapper.TableChangeEvent
	deadline := time.Now().Add(5 * time.Minute)
	for time.Now().Before(deadline) {
		var err error
		events, err = s.scrapper.FetchTableChangeHistory(ctx, fqn, from, time.Now().Add(time.Minute), 100)
		s.Require().NoError(err)
		if len(events) >= 3 {
			break
		}
		time.Sleep(10 * time.Second)
	}

	var operations []string
	for _, e := range events {
		operations = append(operations, e.Operation)
	}
	// Newest first. The INSERT … SELECT into the other table only reads this one.
	s.Equal([]string{"DELETE", "UPDATE", "INSERT"}, operations)
}
