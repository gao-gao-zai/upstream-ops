// Command migrate-sqlite-to-mysql copies the current SQLite data into an
// already AutoMigrated MySQL schema. It intentionally maps only columns that
// exist in both databases so older SQLite schemas remain importable.
package main

import (
	"database/sql"
	"flag"
	"fmt"
	"log"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/glebarez/sqlite"
	_ "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

var identifierRE = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

type columnInfo struct {
	Name          string
	Nullable      bool
	HasDefault    bool
	AutoIncrement bool
}

func main() {
	sourcePath := flag.String("sqlite", "", "path to the SQLite database")
	dsn := flag.String("mysql-dsn", "", "MySQL DSN")
	replace := flag.Bool("replace", false, "truncate destination tables before importing")
	only := flag.String("tables", "", "comma-separated destination tables to migrate (default: all)")
	flag.Parse()
	if strings.TrimSpace(*sourcePath) == "" || strings.TrimSpace(*dsn) == "" || !*replace {
		log.Fatal("usage: migrate-sqlite-to-mysql -sqlite PATH -mysql-dsn DSN -replace")
	}

	source, err := gorm.Open(sqlite.Open(*sourcePath), &gorm.Config{})
	if err != nil {
		log.Fatalf("open sqlite: %v", err)
	}
	sqlSource, err := source.DB()
	if err != nil {
		log.Fatalf("get sqlite connection: %v", err)
	}
	defer sqlSource.Close()

	destination, err := sql.Open("mysql", *dsn)
	if err != nil {
		log.Fatalf("open mysql: %v", err)
	}
	destination.SetMaxOpenConns(2)
	destination.SetMaxIdleConns(2)
	defer destination.Close()
	if err := destination.Ping(); err != nil {
		log.Fatalf("ping mysql: %v", err)
	}

	sourceTables, err := listSourceTables(source)
	if err != nil {
		log.Fatalf("list sqlite tables: %v", err)
	}
	destinationTables, err := listDestinationTables(destination)
	if err != nil {
		log.Fatalf("list mysql tables: %v", err)
	}

	selected := selectTables(destinationTables, *only)
	if _, err := destination.Exec("SET FOREIGN_KEY_CHECKS=0"); err != nil {
		log.Fatalf("disable foreign keys: %v", err)
	}
	defer func() { _, _ = destination.Exec("SET FOREIGN_KEY_CHECKS=1") }()

	for _, table := range selected {
		if _, err := destination.Exec("TRUNCATE TABLE " + quote(table)); err != nil {
			log.Fatalf("truncate %s: %v", table, err)
		}
	}

	var importedTables, skippedTables int
	for _, table := range selected {
		if _, ok := sourceTables[table]; !ok {
			skippedTables++
			log.Printf("skip %s: not present in SQLite", table)
			continue
		}
		if err := migrateTable(source, destination, table); err != nil {
			log.Fatalf("migrate %s: %v", table, err)
		}
		importedTables++
	}

	for table := range sourceTables {
		if _, ok := destinationTablesMap(destinationTables)[table]; !ok {
			log.Printf("skip legacy SQLite table %s: no MySQL target", table)
		}
	}
	log.Printf("migration complete: imported=%d destination tables, empty=%d destination tables", importedTables, skippedTables)
}

func selectTables(all []string, only string) []string {
	if strings.TrimSpace(only) == "" {
		return all
	}
	wanted := map[string]bool{}
	for _, item := range strings.Split(only, ",") {
		name := strings.TrimSpace(item)
		if name != "" {
			wanted[name] = true
		}
	}
	selected := make([]string, 0, len(wanted))
	for _, table := range all {
		if wanted[table] {
			selected = append(selected, table)
		}
	}
	if len(selected) != len(wanted) {
		log.Fatalf("unknown destination table in -tables")
	}
	return selected
}

func listSourceTables(db *gorm.DB) (map[string]bool, error) {
	rows, err := db.Raw("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'").Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tables := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		if !identifierRE.MatchString(name) {
			return nil, fmt.Errorf("unsafe source table name %q", name)
		}
		tables[name] = true
	}
	return tables, rows.Err()
}

func listDestinationTables(db *sql.DB) ([]string, error) {
	rows, err := db.Query("SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA=DATABASE() AND TABLE_TYPE='BASE TABLE'")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		if !identifierRE.MatchString(name) {
			return nil, fmt.Errorf("unsafe destination table name %q", name)
		}
		tables = append(tables, name)
	}
	sort.Strings(tables)
	return tables, rows.Err()
}

func destinationTablesMap(tables []string) map[string]bool {
	result := make(map[string]bool, len(tables))
	for _, table := range tables {
		result[table] = true
	}
	return result
}

func migrateTable(source *gorm.DB, destination *sql.DB, table string) error {
	sourceColumns, err := sourceTableColumns(source, table)
	if err != nil {
		return fmt.Errorf("read source columns: %w", err)
	}
	destinationColumns, err := destinationTableColumns(destination, table)
	if err != nil {
		return fmt.Errorf("read destination columns: %w", err)
	}

	var columns []string
	for _, column := range destinationColumns {
		if _, ok := sourceColumns[column.Name]; ok {
			columns = append(columns, column.Name)
		}
	}
	if len(columns) == 0 {
		return fmt.Errorf("no common columns")
	}
	for _, column := range destinationColumns {
		if _, ok := sourceColumns[column.Name]; ok || column.Nullable || column.HasDefault || column.AutoIncrement {
			continue
		}
		return fmt.Errorf("required MySQL column %s has no SQLite source column/default", column.Name)
	}

	query := "SELECT " + joinQuoted(columns) + " FROM " + quote(table)
	rows, err := source.Raw(query).Rows()
	if err != nil {
		return fmt.Errorf("read rows: %w", err)
	}
	defer rows.Close()

	placeholders := strings.TrimRight(strings.Repeat("?,", len(columns)), ",")
	insert := "INSERT INTO " + quote(table) + " (" + joinQuoted(columns) + ") VALUES (" + placeholders + ")"
	tx, err := destination.Begin()
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	stmt, err := tx.Prepare(insert)
	if err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("prepare insert: %w", err)
	}
	defer stmt.Close()

	var count int64
	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("scan row %d: %w", count+1, err)
		}
		for i, value := range values {
			values[i] = normalizeValue(value)
		}
		if _, err := stmt.Exec(values...); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("insert row %d: %w", count+1, err)
		}
		count++
	}
	if err := rows.Err(); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("iterate rows: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	log.Printf("migrated %-32s rows=%d columns=%d", table, count, len(columns))
	return nil
}

func sourceTableColumns(db *gorm.DB, table string) (map[string]bool, error) {
	rows, err := db.Raw("PRAGMA table_info(" + quote(table) + ")").Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns := map[string]bool{}
	for rows.Next() {
		var cid int
		var name, typ string
		var notNull, primaryKey int
		var defaultValue any
		if err := rows.Scan(&cid, &name, &typ, &notNull, &defaultValue, &primaryKey); err != nil {
			return nil, err
		}
		columns[name] = true
	}
	return columns, rows.Err()
}

func destinationTableColumns(db *sql.DB, table string) ([]columnInfo, error) {
	rows, err := db.Query(`SELECT COLUMN_NAME, IS_NULLABLE, COLUMN_DEFAULT, EXTRA
FROM information_schema.columns WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? ORDER BY ORDINAL_POSITION`, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var columns []columnInfo
	for rows.Next() {
		var name, nullable, extra string
		var defaultValue any
		if err := rows.Scan(&name, &nullable, &defaultValue, &extra); err != nil {
			return nil, err
		}
		columns = append(columns, columnInfo{
			Name:          name,
			Nullable:      nullable == "YES",
			HasDefault:    defaultValue != nil,
			AutoIncrement: strings.Contains(extra, "auto_increment"),
		})
	}
	return columns, rows.Err()
}

func normalizeValue(value any) any {
	if value == nil {
		return nil
	}
	if bytes, ok := value.([]byte); ok {
		return string(bytes)
	}
	if timestamp, ok := value.(time.Time); ok {
		return timestamp.Format("2006-01-02 15:04:05.999999")
	}
	return value
}

func quote(identifier string) string {
	if !identifierRE.MatchString(identifier) {
		panic("unsafe SQL identifier: " + identifier)
	}
	return "`" + identifier + "`"
}

func joinQuoted(identifiers []string) string {
	quoted := make([]string, len(identifiers))
	for i, identifier := range identifiers {
		quoted[i] = quote(identifier)
	}
	return strings.Join(quoted, ",")
}
