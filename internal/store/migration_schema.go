package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// All identifiers used to build SQL come from this list and the embedded
// schema, never from an attached database. Parents precede children. The
// self-reference in memories resolves at the end of its single INSERT.
var migrationTables = []string{
	"events", "memories", "memory_sources", "memory_observations",
	"memory_observation_sources", "memory_embeddings", "topics", "topic_updates",
	"requests", "request_memories", "jobs", "meta",
}

// Only these nullable columns were added to existing Python tables. ALTER
// appends them in a different order from a clean install.
var migrationColumns = map[string][]string{
	"events":   {"user_id TEXT", "project_id TEXT", "cwd TEXT", "content_blob BLOB"},
	"requests": {"user_id TEXT", "project_id TEXT", "cwd TEXT"},
	"memories": {"valid_from TEXT", "valid_until TEXT", "observed_at TEXT"},
}

type schemaObject struct {
	kind, ddl string
}

type importTable struct {
	name    string
	columns []string
}

func catalog(ctx context.Context, tx *sql.Tx, schema string) (map[string]schemaObject, error) {
	rows, err := tx.QueryContext(ctx, "SELECT type,name,sql FROM "+schema+`.sqlite_schema
	    WHERE sql IS NOT NULL AND name NOT IN ('sqlite_stat1','sqlite_stat4') ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	objects := map[string]schemaObject{}
	for rows.Next() {
		var name string
		var obj schemaObject
		if err = rows.Scan(&obj.kind, &name, &obj.ddl); err != nil {
			return nil, err
		}
		if obj.kind != "table" && obj.kind != "index" {
			return nil, errors.New("unexpected trigger or view in source schema")
		}
		objects[name] = obj
	}
	return objects, rows.Err()
}

// Normalize only spacing around punctuation in the shipped CREATE statements.
// Keep defaults, key order, constraints, FTS tokenizer and all other text exact.
func normalizedDDL(ddl string) string {
	return strings.Join(strings.Fields(strings.NewReplacer("(", " ( ", ")", " ) ", ",", " , ").Replace(ddl)), " ")
}

// Strip only a complete, known nullable definition. Any changed type, default,
// constraint, duplicate, or unknown column must still fail the comparison.
func compareDefinition(name string, want, got schemaObject, p *MigrationPlan) error {
	a, b := normalizedDDL(want.ddl), normalizedDDL(got.ddl)
	for _, def := range migrationColumns[name] {
		pattern := ", " + def + " "
		if !strings.Contains(a, pattern) {
			return errors.New("invalid migration column specification")
		}
		a = strings.Replace(a, pattern, "", 1)
		if strings.Contains(b, pattern) {
			b = strings.Replace(b, pattern, "", 1)
		} else {
			p.AddColumns = append(p.AddColumns, name+"."+strings.Fields(def)[0])
		}
	}
	if want.kind != got.kind || a != b {
		return fmt.Errorf("unsupported definition for %s", name)
	}
	return nil
}

func planLayout(ctx context.Context, tx *sql.Tx, p *MigrationPlan) ([]importTable, error) {
	var version, app int
	if err := tx.QueryRowContext(ctx, "PRAGMA prior.user_version").Scan(&version); err != nil {
		return nil, err
	}
	if err := tx.QueryRowContext(ctx, "PRAGMA prior.application_id").Scan(&app); err != nil {
		return nil, err
	}
	if version != 0 || app != 0 {
		return nil, errors.New("unsupported SQLite user_version or application_id")
	}
	current, err := catalog(ctx, tx, "main")
	if err != nil {
		return nil, err
	}
	old, err := catalog(ctx, tx, "prior")
	if err != nil {
		return nil, err
	}
	for name, got := range old {
		want, ok := current[name]
		if !ok {
			return nil, errors.New("unrecognized table or index in source schema")
		}
		if err := compareDefinition(name, want, got, p); err != nil {
			return nil, err
		}
	}
	_, obs := old["memory_observations"]
	_, sources := old["memory_observation_sources"]
	if obs != sources {
		return nil, errors.New("incomplete observation ledger")
	}
	_, p.SourceFTS = old["memories_fts"]
	for name, obj := range current {
		if obj.kind == "table" && name != "memories_fts" && !strings.HasPrefix(name, "memories_fts_") && !slices.Contains(migrationTables, name) {
			return nil, fmt.Errorf("no migration defined for table %s", name)
		}
		_, present := old[name]
		if strings.HasPrefix(name, "memories_fts_") && present != p.SourceFTS {
			return nil, errors.New("incomplete FTS5 shadow tables")
		}
		if !present && obj.kind == "index" {
			p.CreateIndexes = append(p.CreateIndexes, name)
		}
	}
	slices.Sort(p.CreateIndexes)
	slices.Sort(p.AddColumns)
	var tables []importTable
	for _, name := range migrationTables {
		if _, ok := old[name]; !ok {
			switch name {
			case "memory_observations", "memory_observation_sources", "meta":
				p.CreateTables = append(p.CreateTables, name)
				continue
			default:
				return nil, fmt.Errorf("missing required Infinitum table %s", name)
			}
		}
		// Get column names from the pristine main schema only.
		rows, err := tx.QueryContext(ctx, "SELECT * FROM main."+name+" LIMIT 0")
		if err != nil {
			return nil, err
		}
		columns, err := rows.Columns()
		rows.Close()
		if err != nil {
			return nil, err
		}
		columns = slices.DeleteFunc(columns, func(c string) bool { return slices.Contains(p.AddColumns, name+"."+c) })
		tables = append(tables, importTable{name, columns})
	}
	return tables, nil
}
