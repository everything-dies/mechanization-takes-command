package repro

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// SQLOptions controls the generated transaction.
type SQLOptions struct {
	TableOrder          []string
	OnConflictDoNothing bool
	TenantSetting       string
	TenantValue         string
}

// SQLExecutor executes a SQL transaction.
type SQLExecutor interface {
	Exec(ctx context.Context, sql string) error
}

var sqlIdentifier = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
var sqlSetting = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_.]*$`)
var sqlNumber = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)

func sqlString(value string) (string, error) {
	if strings.ContainsRune(value, 0) {
		return "", errors.New("SQL strings cannot contain NUL")
	}
	value = strings.ReplaceAll(value, "'", "''")
	if strings.Contains(value, `\`) {
		return "E'" + strings.ReplaceAll(value, `\`, `\\`) + "'", nil
	}
	return "'" + value + "'", nil
}

func sqlValue(value any) (string, error) {
	if value == nil {
		return "NULL", nil
	}
	if number, ok := value.(json.Number); ok {
		if !sqlNumber.MatchString(string(number)) {
			return "", fmt.Errorf("invalid number %q", number)
		}
		return string(number), nil
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Bool:
		if v.Bool() {
			return "TRUE", nil
		}
		return "FALSE", nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(v.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(v.Uint(), 10), nil
	case reflect.Float32, reflect.Float64:
		number := strconv.FormatFloat(v.Float(), 'g', -1, v.Type().Bits())
		if !sqlNumber.MatchString(number) {
			return "", fmt.Errorf("invalid number %q", number)
		}
		return number, nil
	case reflect.String:
		return sqlString(v.String())
	case reflect.Map, reflect.Slice, reflect.Array:
		data, err := json.Marshal(value)
		if err != nil {
			return "", err
		}
		literal, err := sqlString(string(data))
		if err != nil {
			return "", err
		}
		return literal + "::jsonb", nil
	default:
		return "", fmt.Errorf("unsupported SQL value %T", value)
	}
}

// WriteSQL writes deterministic PostgreSQL inserts for a sanitized bundle.
func WriteSQL(w io.Writer, bundle Bundle, opts SQLOptions) error {
	if err := bundle.Validate(); err != nil {
		return err
	}
	var out bytes.Buffer
	out.WriteString("BEGIN;\n")
	if opts.TenantSetting != "" {
		if !sqlSetting.MatchString(opts.TenantSetting) {
			return fmt.Errorf("invalid setting %q", opts.TenantSetting)
		}
		value, err := sqlString(opts.TenantValue)
		if err != nil {
			return err
		}
		fmt.Fprintf(&out, "SELECT set_config('%s', %s, true);\n", opts.TenantSetting, value)
	}
	order := make([]string, 0, len(bundle.Tables))
	seen := make(map[string]bool)
	for _, table := range append(slices.Clone(opts.TableOrder), slices.Sorted(maps.Keys(bundle.Tables))...) {
		if !sqlIdentifier.MatchString(table) {
			return fmt.Errorf("invalid table %q", table)
		}
		if _, ok := bundle.Tables[table]; ok && !seen[table] {
			order = append(order, table)
			seen[table] = true
		}
	}
	for _, table := range order {
		for _, row := range bundle.Tables[table] {
			columns := slices.Sorted(maps.Keys(row))
			values := make([]string, 0, len(columns))
			for i, column := range columns {
				if !sqlIdentifier.MatchString(column) {
					return fmt.Errorf("invalid column %q", column)
				}
				value, err := sqlValue(row[column])
				if err != nil {
					return fmt.Errorf("%s.%s: %w", table, column, err)
				}
				values = append(values, value)
				columns[i] = `"` + column + `"`
			}
			fmt.Fprintf(&out, `INSERT INTO "%s"`, table)
			if len(columns) == 0 {
				out.WriteString(" DEFAULT VALUES")
			} else {
				fmt.Fprintf(&out, " (%s) VALUES (%s)", strings.Join(columns, ", "), strings.Join(values, ", "))
			}
			if opts.OnConflictDoNothing {
				out.WriteString(" ON CONFLICT DO NOTHING")
			}
			out.WriteString(";\n")
		}
	}
	out.WriteString("COMMIT;\n")
	_, err := io.Copy(w, &out)
	return err
}

// Rehydrate executes a generated transaction.
func Rehydrate(ctx context.Context, exec SQLExecutor, bundle Bundle, opts SQLOptions) error {
	var out bytes.Buffer
	if err := WriteSQL(&out, bundle, opts); err != nil {
		return err
	}
	return exec.Exec(ctx, out.String())
}
