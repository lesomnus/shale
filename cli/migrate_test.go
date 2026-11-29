package cli

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	entsql "github.com/protobuf-orm/ent/dialect/sql"
	"github.com/protobuf-orm/ent/dialect/sql/schema"
	"github.com/protobuf-orm/ent/schema/field"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/lesomnus/payday/config"

	"github.com/lesomnus/shale/api"
	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/ent"
	entmigrate "github.com/lesomnus/shale/internal/ent/migrate"
)

// TestMovedIndexes holds the names Migrate moves to the schema: each is
// taken to an index this build declares on its table, from a name it does
// not declare.
func TestMovedIndexes(t *testing.T) {
	declared := map[string]map[string]bool{}
	for _, tb := range entmigrate.Tables {
		declared[tb.Name] = map[string]bool{}
		for _, idx := range tb.Indexes {
			declared[tb.Name][idx.Name] = true
		}
	}
	for _, v := range moved {
		require.True(t, declared[v.Table][v.To], "%s.%s is no index this schema declares", v.Table, v.To)
		require.False(t, declared[v.Table][v.From], "%s.%s is an index this schema declares", v.Table, v.From)
	}
}

// TestMigrateMovesAnIndexWhoseColumnsChanged is a database an earlier build
// made, as one index of it: the lamina's by source and time, which that
// build stored with the field first, under the name of those columns. The
// migration leaves the index the schema declares, in its order, and not
// the old one beside it.
func TestMigrateMovesAnIndexWhoseColumnsChanged(t *testing.T) {
	ctx := context.Background()
	c := config.DbConfig{Driver: "sqlite3", Dsn: "file:" + filepath.Join(t.TempDir(), "shale.db") + "?_pragma=foreign_keys(1)"}
	db, dia, err := c.Open(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	s := &cmd.Server{Db: db, Drv: entsql.OpenDB(dia, db), Dialect: dia}
	require.NoError(t, Migrate(ctx, s))

	for _, q := range []string{
		`DROP INDEX lamina_source_time`,
		`CREATE INDEX lamina_date_started_source_id ON lamina (date_started, source_id)`,
	} {
		_, err := s.Db.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}
	require.NoError(t, Migrate(ctx, s))

	rows, err := s.Db.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'lamina'`)
	require.NoError(t, err)
	var names []string
	for rows.Next() {
		var v string
		require.NoError(t, rows.Scan(&v))
		names = append(names, v)
	}
	require.NoError(t, rows.Err())
	require.NotContains(t, names, "lamina_date_started_source_id")
	require.Contains(t, names, "lamina_source_time")

	rows, err = s.Db.QueryContext(ctx, `SELECT name FROM pragma_index_info('lamina_source_time') ORDER BY seqno`)
	require.NoError(t, err)
	var cols []string
	for rows.Next() {
		var v string
		require.NoError(t, rows.Scan(&v))
		cols = append(cols, v)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []string{"source_id", "date_started"}, cols)
}

// oldMoment is a moment named by a verb in the present tense, the manner
// #358 renamed: `date_expires`, `date_cert_expires`, `date_ends`.
var oldMoment = regexp.MustCompile(`^date_(\w+_)?(expires|ends|lapses)$`)

// isMomentName is payday's rule for the name of a column that holds a
// moment: `date_` and its event, and not in the present tense. #360
// renamed the columns that held one under another name.
func isMomentName(name string) bool {
	return strings.HasPrefix(name, "date_") && !oldMoment.MatchString(name)
}

// TestRenamedColumns holds the columns Migrate carries to the schema: each
// is taken to a column this build declares on its table, from a name it
// does not declare and the rule refuses. And every column of a time this
// schema declares is named by the rule, so that a later one written to
// another habit, which this list would have to name, fails here.
func TestRenamedColumns(t *testing.T) {
	declared := map[string]map[string]bool{}
	for _, tb := range entmigrate.Tables {
		declared[tb.Name] = map[string]bool{}
		for _, c := range tb.Columns {
			declared[tb.Name][c.Name] = true
			if c.Type == field.TypeTime {
				require.True(t, isMomentName(c.Name), "%s.%s holds a moment; name it date_ and its event in the past tense", tb.Name, c.Name)
			}
		}
	}
	for _, v := range renamed {
		require.True(t, declared[v.Table][v.To], "%s.%s is no column this schema declares", v.Table, v.To)
		require.False(t, declared[v.Table][v.From], "%s.%s is a column this schema declares", v.Table, v.From)
		require.False(t, isMomentName(v.From), "%s.%s is a name the test above takes", v.Table, v.From)
	}
}

// TestRenamedColumnsGoBack holds the operations page to the list: §32.6
// and §32.7, the upgrade notes of the two changes, give the statement that
// takes each column back, for an operator who returns to the build before.
func TestRenamedColumnsGoBack(t *testing.T) {
	b, err := os.ReadFile("../docs/09-operations.md")
	require.NoError(t, err)
	section := func(heading string) string {
		_, after, ok := strings.Cut(string(b), "\n"+heading)
		require.True(t, ok, "no %s", heading)
		if i := strings.Index(after, "\n#"); i >= 0 {
			after = after[:i]
		}
		require.NotEmpty(t, after, heading)

		return after
	}
	notes := section("### 32.6 ") + section("### 32.7 ")
	for _, v := range renamed {
		require.Contains(t, notes, fmt.Sprintf("ALTER TABLE %s RENAME COLUMN %s TO %s;", v.Table, v.To, v.From))
	}
}

// dbCatalog is what the tests of a migration ask a database of one dialect.
type dbCatalog struct {
	// arg is the placeholder of the i-th argument, from 1.
	arg func(i int) string
	// columns lists a table's columns by name, and indexes its indexes as
	// (index, column) in the index's order.
	columns string
	indexes string
	// timeType is the type the migration gives a time.
	timeType string
}

var sqliteDb = dbCatalog{
	arg:      func(int) string { return "?" },
	columns:  `SELECT name FROM pragma_table_info(?) ORDER BY cid`,
	indexes:  `SELECT il.name, ii.name FROM pragma_index_list(?) il, pragma_index_info(il.name) ii ORDER BY il.name, ii.seqno`,
	timeType: "datetime",
}

var pgDb = dbCatalog{
	arg:     func(i int) string { return fmt.Sprintf("$%d", i) },
	columns: `SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1 ORDER BY ordinal_position`,
	indexes: `SELECT i.relname, a.attname
		FROM pg_index x
		JOIN pg_class i ON i.oid = x.indexrelid
		JOIN pg_class t ON t.oid = x.indrelid
		JOIN pg_namespace n ON n.oid = t.relnamespace
		CROSS JOIN LATERAL unnest(x.indkey) WITH ORDINALITY AS k(attnum, ord)
		JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
		WHERE n.nspname = current_schema() AND t.relname = $1
		ORDER BY i.relname, k.ord`,
	timeType: "timestamp with time zone",
}

// shape is what a database holds of the tables `renamed` names: each
// table's columns, and each of its indexes with its columns in order.
func shape(t *testing.T, ctx context.Context, s *cmd.Server, c dbCatalog) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	seen := map[string]bool{}
	for _, v := range renamed {
		if seen[v.Table] {
			continue
		}
		seen[v.Table] = true
		rows, err := s.Db.QueryContext(ctx, c.columns, v.Table)
		require.NoError(t, err)
		for rows.Next() {
			var name string
			require.NoError(t, rows.Scan(&name))
			out[v.Table] = append(out[v.Table], name)
		}
		require.NoError(t, rows.Err())
		rows.Close()

		rows, err = s.Db.QueryContext(ctx, c.indexes, v.Table)
		require.NoError(t, err)
		for rows.Next() {
			var idx, col string
			require.NoError(t, rows.Scan(&idx, &col))
			out[v.Table+" "+idx] = append(out[v.Table+" "+idx], col)
		}
		require.NoError(t, rows.Err())
		rows.Close()
	}

	return out
}

// requireDeclared is that every table `renamed` names holds each column
// this schema declares on it under its name, none by an old name, and
// each index the schema declares over the columns it declares, in order.
func requireDeclared(t *testing.T, got map[string][]string) {
	t.Helper()
	tables := map[string]*schema.Table{}
	for _, tb := range entmigrate.Tables {
		tables[tb.Name] = tb
	}
	for _, v := range renamed {
		tb := tables[v.Table]
		require.Contains(t, got[v.Table], v.To, "%s", v.Table)
		require.NotContains(t, got[v.Table], v.From, "%s", v.Table)
		for _, c := range tb.Columns {
			require.Contains(t, got[v.Table], c.Name, "%s", v.Table)
		}
		for _, idx := range tb.Indexes {
			var cols []string
			for _, c := range idx.Columns {
				cols = append(cols, c.Name)
			}
			require.Equal(t, cols, got[v.Table+" "+idx.Name], "the index %s of %s", idx.Name, v.Table)
		}
	}
}

// insertRow writes a row into `tb` by SQL, with a value in each column
// that must have one, and a row of its own in each table it must point at:
// one row per table, kept in `made`. It answers the row's key.
func insertRow(t *testing.T, ctx context.Context, s *cmd.Server, c dbCatalog, tb *schema.Table, made map[string]string) string {
	t.Helper()
	if id, ok := made[tb.Name]; ok {
		return id
	}
	require.Len(t, tb.PrimaryKey, 1, "%s", tb.Name)
	require.Equal(t, field.TypeUuid, tb.PrimaryKey[0].Type, "%s", tb.Name)
	made[tb.Name] = "" // a cycle of required references is refused below
	refs := map[string]*schema.Table{}
	for _, fk := range tb.ForeignKeys {
		refs[fk.Columns[0].Name] = fk.RefTable
	}

	var names, args []string
	var vals []any
	key := ""
	for _, col := range tb.Columns {
		var v any
		switch ref, ok := refs[col.Name]; {
		case col == tb.PrimaryKey[0]:
			key = newKey(t)
			v = key
		case col.Nullable || col.Default != nil:
			continue
		case ok:
			if k, ok := made[ref.Name]; ok && k == "" {
				t.Fatalf("%s.%s: a cycle of required references", tb.Name, col.Name)
			}
			v = insertRow(t, ctx, s, c, ref, made)
		default:
			switch col.Type {
			case field.TypeBool:
				v = false
			case field.TypeBytes:
				v = []byte{}
			case field.TypeFloat64:
				v = 0.0
			case field.TypeInt32, field.TypeInt64, field.TypeUint32:
				v = 0
			case field.TypeJson:
				v = "{}"
			case field.TypeString:
				v = ""
			case field.TypeTime:
				v = time.Now().UTC()
			case field.TypeUuid:
				v = newKey(t)
			default:
				t.Fatalf("%s.%s: no value for %s", tb.Name, col.Name, col.Type)
			}
		}
		names = append(names, `"`+col.Name+`"`)
		args = append(args, c.arg(len(vals)+1))
		vals = append(vals, v)
	}
	q := fmt.Sprintf(`INSERT INTO %q (%s) VALUES (%s)`, tb.Name, strings.Join(names, ", "), strings.Join(args, ", "))
	_, err := s.Db.ExecContext(ctx, q, vals...)
	require.NoError(t, err, q)
	made[tb.Name] = key

	return key
}

func newKey(t *testing.T) string {
	var b [16]byte
	_, err := rand.Read(b[:])
	require.NoError(t, err)
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80

	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// requireMigrateCarriesRenamedColumns is a database an earlier build made,
// as the columns of `renamed`: each under its old name, and the node's
// certificate's end both under its old name and under its new one beside
// it, as a migration run without the rename leaves a table it does not
// make again. An attempt and a node hold an end in the old column, a
// camera job its lease's end, and a delegation both bounds of its
// recordings. Migrate
// takes each column to its new name with what it held, leaves every index
// the schema declares over it, and changes nothing the second time.
func requireMigrateCarriesRenamedColumns(t *testing.T, ctx context.Context, s *cmd.Server, c dbCatalog) {
	require.NoError(t, Migrate(ctx, s))
	for _, v := range renamed {
		q := fmt.Sprintf(`ALTER TABLE %q RENAME COLUMN %q TO %q`, v.Table, v.To, v.From)
		_, err := s.Db.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}
	_, err := s.Db.ExecContext(ctx, `ALTER TABLE "node" ADD COLUMN "date_cert_expired" `+c.timeType)
	require.NoError(t, err)

	made := map[string]string{}
	attempt := insertRow(t, ctx, s, c, entmigrate.AttemptTable, made)
	node := made["node"]
	require.NotEmpty(t, node, "an attempt points at a node")
	job := insertRow(t, ctx, s, c, entmigrate.CamerajobTable, made)
	delegation := insertRow(t, ctx, s, c, entmigrate.DelegationTable, made)
	ends := time.Date(2026, 11, 29, 9, 30, 15, 123456000, time.UTC)
	certEnds := ends.Add(90 * 24 * time.Hour)
	leaseEnds := ends.Add(time.Minute)
	recordingsFrom, recordingsTo := ends.Add(-24*time.Hour), ends.Add(-time.Hour)
	for _, q := range []struct {
		sql string
		at  time.Time
		key string
	}{
		{`UPDATE "attempt" SET "date_expires" = ` + c.arg(1) + ` WHERE "id" = ` + c.arg(2), ends, attempt},
		{`UPDATE "node" SET "date_cert_expires" = ` + c.arg(1) + ` WHERE "id" = ` + c.arg(2), certEnds, node},
		{`UPDATE "camerajob" SET "lease_expires" = ` + c.arg(1) + ` WHERE "id" = ` + c.arg(2), leaseEnds, job},
		{`UPDATE "delegation" SET "recordings_from" = ` + c.arg(1) + ` WHERE "id" = ` + c.arg(2), recordingsFrom, delegation},
		{`UPDATE "delegation" SET "recordings_to" = ` + c.arg(1) + ` WHERE "id" = ` + c.arg(2), recordingsTo, delegation},
	} {
		r, err := s.Db.ExecContext(ctx, q.sql, q.at, q.key)
		require.NoError(t, err, q.sql)
		n, err := r.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 1, n, q.sql)
	}

	require.NoError(t, Migrate(ctx, s))
	carried := shape(t, ctx, s, c)
	requireDeclared(t, carried)

	db := ent.NewClient(ent.Driver(s.Drv))
	at, err := db.Attempt.Query().Only(ctx)
	require.NoError(t, err)
	require.True(t, ends.Equal(at.DateExpired), "the attempt's end: %s, written %s", at.DateExpired, ends)
	n, err := db.Node.Query().Only(ctx)
	require.NoError(t, err)
	require.NotNil(t, n.DateCertExpired, "the node's certificate's end")
	require.True(t, certEnds.Equal(*n.DateCertExpired), "the node's certificate's end: %s, written %s", *n.DateCertExpired, certEnds)
	j, err := db.CameraJob.Query().Only(ctx)
	require.NoError(t, err)
	require.NotNil(t, j.DateLeaseExpired, "the job's lease's end")
	require.True(t, leaseEnds.Equal(*j.DateLeaseExpired), "the job's lease's end: %s, written %s", *j.DateLeaseExpired, leaseEnds)
	dg, err := db.Delegation.Query().Only(ctx)
	require.NoError(t, err)
	require.NotNil(t, dg.DateRecordingsFrom, "the delegation's first bound")
	require.NotNil(t, dg.DateRecordingsTo, "the delegation's last bound")
	require.True(t, recordingsFrom.Equal(*dg.DateRecordingsFrom), "the delegation's first bound: %s, written %s", *dg.DateRecordingsFrom, recordingsFrom)
	require.True(t, recordingsTo.Equal(*dg.DateRecordingsTo), "the delegation's last bound: %s, written %s", *dg.DateRecordingsTo, recordingsTo)

	require.NoError(t, Migrate(ctx, s))
	require.Equal(t, carried, shape(t, ctx, s, c), "the second migration changes nothing")
}

// requireMigrateIsAsItWas is Migrate on an empty database and on one this
// build made: the schema's columns and indexes, and nothing moved the
// second time.
func requireMigrateIsAsItWas(t *testing.T, ctx context.Context, s *cmd.Server, c dbCatalog) {
	require.NoError(t, Migrate(ctx, s))
	made := shape(t, ctx, s, c)
	requireDeclared(t, made)
	require.NoError(t, Migrate(ctx, s))
	require.Equal(t, made, shape(t, ctx, s, c))
}

func sqliteServer(t *testing.T, ctx context.Context) *cmd.Server {
	t.Helper()
	c := config.DbConfig{Driver: "sqlite3", Dsn: "file:" + filepath.Join(t.TempDir(), "shale.db") + "?_pragma=foreign_keys(1)"}
	db, dia, err := c.Open(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })

	return &cmd.Server{Db: db, Drv: entsql.OpenDB(dia, db), Dialect: dia}
}

func TestMigrateCarriesRenamedColumns(t *testing.T) {
	ctx := context.Background()
	requireMigrateCarriesRenamedColumns(t, ctx, sqliteServer(t, ctx), sqliteDb)
}

func TestMigrateOfThisBuildIsAsItWas(t *testing.T) {
	ctx := context.Background()
	requireMigrateIsAsItWas(t, ctx, sqliteServer(t, ctx), sqliteDb)
}

// oldMember is oldMoment as protobuf's JSON names it: `dateExpires`,
// `dateProbationEnds`.
var oldMember = regexp.MustCompile(`^date([A-Z][A-Za-z0-9]*)?(Expires|Ends|Lapses)$`)

// isMomentMember is isMomentName as protobuf's JSON names it: `date`, a
// word, and not in the present tense.
func isMomentMember(name string) bool {
	return regexp.MustCompile(`^date[A-Z]`).MatchString(name) && !oldMember.MatchString(name)
}

// notMoments are the fields of a time a message may name otherwise, each
// for what it is for. A version is a row's date_updated handed back to be
// compared, and is named for that; exp and iat are RFC 7519's registered
// claims, in a message that keeps that vocabulary's aud beside them.
var notMoments = map[string]string{
	"expected_version":                  "a version: the row's date_updated, handed back to be compared",
	"expected_network_version":          "a version: the network's date_updated, handed back to be compared",
	"network_version":                   "a version: the network's date_updated, handed back to be compared",
	string(tokenClaims.Name()) + ".exp": "RFC 7519's registered claim",
	string(tokenClaims.Name()) + ".iat": "RFC 7519's registered claim",
}

var tokenClaims = (&api.TokenClaims{}).ProtoReflect().Descriptor()

// requireMomentNamed is that a field of a time is named by the rule, or is
// one of notMoments.
func requireMomentNamed(t *testing.T, fd protoreflect.FieldDescriptor, at string) {
	t.Helper()
	if fd.Message() == nil || fd.Message().FullName() != "google.protobuf.Timestamp" {
		return
	}
	if _, ok := notMoments[string(fd.Name())]; ok {
		return
	}
	if _, ok := notMoments[string(fd.ContainingMessage().Name())+"."+string(fd.Name())]; ok {
		return
	}
	require.True(t, isMomentMember(fd.JSONName()), "%s holds a moment; name it date_ and its event in the past tense, and list it for rename.Members where a column holds it", at)
}

// storedMessages is the message each column holds that keeps a message as
// its protobuf JSON, by table and column, read off the generated entities:
// each entity's client answers its row by `Get`, and a field of the row
// whose type is a message, or a list of one, is such a column.
func storedMessages(t *testing.T) map[string]map[string]protoreflect.MessageDescriptor {
	t.Helper()
	msg := reflect.TypeFor[proto.Message]()
	out := map[string]map[string]protoreflect.MessageDescriptor{}
	ct := reflect.TypeFor[ent.Client]()
	for i := range ct.NumField() {
		get, ok := ct.Field(i).Type.MethodByName("Get")
		if !ok || get.Type.NumOut() != 2 || get.Type.Out(0).Kind() != reflect.Pointer {
			continue
		}
		row := get.Type.Out(0).Elem()
		table := strings.ToLower(row.Name())
		for j := range row.NumField() {
			f := row.Field(j)
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			ft := f.Type
			if ft.Kind() == reflect.Slice {
				ft = ft.Elem()
			}
			if name == "" || !ft.Implements(msg) {
				continue
			}
			if out[table] == nil {
				out[table] = map[string]protoreflect.MessageDescriptor{}
			}
			out[table][name] = reflect.Zero(ft).Interface().(proto.Message).ProtoReflect().Descriptor()
		}
	}

	return out
}

// TestRenamedMembers holds the members Migrate carries to the schema.
// Each path leads, by JSON names, from its column's message to a message
// with a field of the new name and none of the old: payday's
// rename.Members finds nothing on a path that names nothing, and says
// nothing either. And no field of any message a column holds, however
// deep, holds a moment under a name the rule refuses, so a later one
// written to another habit, which this list would have to name, fails
// here.
func TestRenamedMembers(t *testing.T) {
	stored := storedMessages(t)
	declared := map[string]bool{}
	for _, tb := range entmigrate.Tables {
		for _, c := range tb.Columns {
			if c.Type == field.TypeJson {
				declared[tb.Name+"."+c.Name] = true
			}
		}
	}
	for table, cols := range stored {
		for col := range cols {
			require.True(t, declared[table+"."+col], "%s.%s is no JSON column this schema declares", table, col)
		}
	}
	require.NotEmpty(t, stored["device"]["quarantine"], "the columns are read off the entities")

	for _, v := range renamedMembers {
		md := stored[v.Table][v.Column]
		require.NotNil(t, md, "%s.%s holds no message", v.Table, v.Column)
		var mapped protoreflect.FieldDescriptor
		for _, step := range v.Path {
			if step == "*" {
				require.NotNil(t, mapped, "%s.%s %v: * where there is no map", v.Table, v.Column, v.Path)
				md, mapped = mapped.MapValue().Message(), nil
				require.NotNil(t, md, "%s.%s %v: a map of no message", v.Table, v.Column, v.Path)
				continue
			}
			require.Nil(t, mapped, "%s.%s %v: a map is gone into by *", v.Table, v.Column, v.Path)
			fd := md.Fields().ByJSONName(step)
			require.NotNil(t, fd, "%s.%s %v: %s has no member %s", v.Table, v.Column, v.Path, md.FullName(), step)
			if fd.IsMap() {
				mapped = fd
				continue
			}
			require.NotNil(t, fd.Message(), "%s.%s %v: %s is no message", v.Table, v.Column, v.Path, step)
			md = fd.Message()
		}
		require.Nil(t, mapped, "%s.%s %v: a map is gone into by *", v.Table, v.Column, v.Path)
		require.NotNil(t, md.Fields().ByJSONName(v.To), "%s.%s %v: %s has no member %s", v.Table, v.Column, v.Path, md.FullName(), v.To)
		require.Nil(t, md.Fields().ByJSONName(v.From), "%s.%s %v: %s still has %s", v.Table, v.Column, v.Path, md.FullName(), v.From)
		require.False(t, isMomentMember(v.From), "%s is a name the walk below takes", v.From)
	}

	var walk func(md protoreflect.MessageDescriptor, at string, seen map[protoreflect.FullName]bool)
	walk = func(md protoreflect.MessageDescriptor, at string, seen map[protoreflect.FullName]bool) {
		if seen[md.FullName()] {
			return
		}
		seen[md.FullName()] = true
		fs := md.Fields()
		for i := range fs.Len() {
			fd := fs.Get(i)
			path := at + "." + fd.JSONName()
			requireMomentNamed(t, fd, path)
			if fd.IsMap() {
				fd = fd.MapValue()
				path += ".*"
			}
			if fd.Message() != nil {
				walk(fd.Message(), path, seen)
			}
		}
	}
	for table, cols := range stored {
		for col, md := range cols {
			walk(md, table+"."+col, map[protoreflect.FullName]bool{})
		}
	}
}

// TestEveryMomentIsADate is the rule over every message of Shale's own,
// stored or not: its requests and answers, its hosts' messages and what
// it signs. A field of a time is named date_ and its event in the past
// tense, but for notMoments. payday's entities, copied in under
// shale/payday, are payday's to name.
func TestEveryMomentIsADate(t *testing.T) {
	n := 0
	var walk func(ms protoreflect.MessageDescriptors)
	walk = func(ms protoreflect.MessageDescriptors) {
		for i := range ms.Len() {
			md := ms.Get(i)
			if md.IsMapEntry() {
				continue
			}
			fs := md.Fields()
			for j := range fs.Len() {
				n++
				requireMomentNamed(t, fs.Get(j), string(fs.Get(j).FullName()))
			}
			walk(md.Messages())
		}
	}
	files := 0
	protoregistry.GlobalFiles.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		if strings.HasPrefix(fd.Path(), "shale/") && !strings.HasPrefix(fd.Path(), "shale/payday/") {
			files++
			walk(fd.Messages())
		}

		return true
	})
	require.NotZero(t, files, "Shale's files are registered")
	require.NotZero(t, n)
	require.Equal(t, tokenClaims.ParentFile().Path(), "shale/common.proto")
}

// requireMigrateCarriesRenamedMembers is a database an earlier build made,
// as columns that hold a message whose members were renamed: rows written
// by SQL as that build's protojson wrote them, a device's quarantine with
// the moment it was put there and both of its ends, a camera device's
// factory TLS plan, transport state of two candidates, one with a grant
// and an endpoint, its enrolment and clock observations, a camera
// binding's applied application with its runtime's media, and a camera
// job's observation with its live frames, its verification and a
// provisioning run's moments. Migrate takes each member to its new name,
// and the store reads each moment as written; the second time it changes
// nothing.
func requireMigrateCarriesRenamedMembers(t *testing.T, ctx context.Context, s *cmd.Server, c dbCatalog) {
	require.NoError(t, Migrate(ctx, s))
	made := map[string]string{}
	device := insertRow(t, ctx, s, c, entmigrate.DeviceTable, made)
	camera := insertRow(t, ctx, s, c, entmigrate.CameradeviceTable, made)
	binding := insertRow(t, ctx, s, c, entmigrate.CamerabindingTable, made)
	job := insertRow(t, ctx, s, c, entmigrate.CamerajobTable, made)

	at := func(d time.Duration) time.Time {
		return time.Date(2026, 11, 29, 9, 30, 15, 123456000, time.UTC).Add(d)
	}
	stamp := func(d time.Duration) string { return at(d).Format(time.RFC3339Nano) }
	quarantine := `{"date":"` + stamp(0) + `","reason":"score 31.0","score":31,"recentErrors":["` + stamp(0) + ` read error"],` +
		`"dateProbationEnds":"` + stamp(7*24*time.Hour) + `","dateCooldownEnds":"` + stamp(24*time.Hour) + `"}`
	factory := `{"plan":{"assignmentGeneration":"3","endpoint":"https://192.0.2.10:443","dateIssued":"` + stamp(0) + `","dateExpires":"` + stamp(2*time.Minute) + `","operationKey":"k"},` +
		`"dateTrusted":"` + stamp(time.Minute) + `"}`
	transport := `{"candidates":[` +
		`{"id":"c1","state":"pending","dateObserved":"` + stamp(0) + `","dateExpires":"` + stamp(2*time.Minute) + `",` +
		`"grant":{"candidateId":"c1","endpoint":"https://192.0.2.20:443","dateIssued":"` + stamp(0) + `","dateExpires":"` + stamp(3*time.Minute) + `"}},` +
		`{"id":"c2","state":"operator_required","code":"key_mismatch","dateObserved":"` + stamp(time.Second) + `","dateExpires":"` + stamp(4*time.Minute) + `",` +
		`"endpoints":[{"uri":"rtsp://192.0.2.20/stream","provenance":"discovered","observedAt":"` + stamp(5*time.Second) + `"}]}]}`
	enrollment := `{"code":"e1","observedAt":"` + stamp(6*time.Second) + `","discoveryId":"d1"}`
	clock := `{"offsetMs":"-1500","rttMs":"40","mode":"NTP","observedAt":"` + stamp(7*time.Second) + `"}`
	applied := `{"sequence":"2","captureEpoch":"e","dateStarted":"` + stamp(0) + `","dateApplied":"` + stamp(10*time.Second) + `",` +
		`"media":{"profile":{"codec":"h264"},"firstMediaAt":"` + stamp(8*time.Second) + `","lastMediaAt":"` + stamp(9*time.Second) + `","frames":"10","keyframes":"1"},` +
		`"drainCutoff":"` + stamp(11*time.Second) + `","drainDeadline":"` + stamp(12*time.Second) + `"}`
	observed := `{"code":"ok","liveDecodedFrames":"30","liveFirstFrameAt":"` + stamp(13*time.Second) + `","liveLastFrameAt":"` + stamp(14*time.Second) + `",` +
		`"verified":{"decoded":true,"observedAt":"` + stamp(15*time.Second) + `"},` +
		`"progress":{"schemaVersion":1,"stage":"verified","version":"4","createdAt":"` + stamp(0) + `","updatedAt":"` + stamp(16*time.Second) + `",` +
		`"inspection":{"device":{"id":"d","evidence":{"items":[{"source":"onvif","at":"` + stamp(17*time.Second) + `","authenticated":true}]}},` +
		`"current":{"firmware":"1.0","observedAt":"` + stamp(18*time.Second) + `"}},` +
		`"binding":{"bindingId":"b","deployedAt":"` + stamp(19*time.Second) + `","committed":true,"committedAt":"` + stamp(20*time.Second) + `"},` +
		`"events":{"items":[{"at":"` + stamp(21*time.Second) + `","stage":"verified"}]}}}`
	for _, q := range []struct {
		sql string
		v   string
		key string
	}{
		{`UPDATE "device" SET "quarantine" = ` + c.arg(1) + ` WHERE "id" = ` + c.arg(2), quarantine, device},
		{`UPDATE "cameradevice" SET "factory_tls" = ` + c.arg(1) + ` WHERE "id" = ` + c.arg(2), factory, camera},
		{`UPDATE "cameradevice" SET "transport" = ` + c.arg(1) + ` WHERE "id" = ` + c.arg(2), transport, camera},
		{`UPDATE "cameradevice" SET "enrollment" = ` + c.arg(1) + ` WHERE "id" = ` + c.arg(2), enrollment, camera},
		{`UPDATE "cameradevice" SET "clock" = ` + c.arg(1) + ` WHERE "id" = ` + c.arg(2), clock, camera},
		{`UPDATE "camerabinding" SET "applied_application" = ` + c.arg(1) + ` WHERE "id" = ` + c.arg(2), applied, binding},
		{`UPDATE "camerajob" SET "observed" = ` + c.arg(1) + ` WHERE "id" = ` + c.arg(2), observed, job},
	} {
		r, err := s.Db.ExecContext(ctx, q.sql, q.v, q.key)
		require.NoError(t, err, q.sql)
		n, err := r.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 1, n, q.sql)
	}

	require.NoError(t, Migrate(ctx, s))
	db := ent.NewClient(ent.Driver(s.Drv))
	d, err := db.Device.Query().Only(ctx)
	require.NoError(t, err)
	q := d.Quarantine
	require.NotNil(t, q)
	require.True(t, at(7*24*time.Hour).Equal(q.GetDateProbationEnded().AsTime()), "the probation's end: %v", q.GetDateProbationEnded())
	require.True(t, at(24*time.Hour).Equal(q.GetDateCooldownEnded().AsTime()), "the cool-down's end: %v", q.GetDateCooldownEnded())
	require.True(t, at(0).Equal(q.GetDateHealthChanged().AsTime()), "when it was put there: %v", q.GetDateHealthChanged())
	require.Equal(t, "score 31.0", q.GetReason(), "the rest is as it was")
	require.Len(t, q.GetRecentErrors(), 1)

	cd, err := db.CameraDevice.Query().Only(ctx)
	require.NoError(t, err)
	plan := cd.FactoryTls.GetPlan()
	require.True(t, at(2*time.Minute).Equal(plan.GetDateExpired().AsTime()), "the plan's end: %v", plan.GetDateExpired())
	require.EqualValues(t, 3, plan.GetAssignmentGeneration())
	require.True(t, at(time.Minute).Equal(cd.FactoryTls.GetDateTrusted().AsTime()))
	cs := cd.Transport.GetCandidates()
	require.Len(t, cs, 2)
	require.True(t, at(2*time.Minute).Equal(cs[0].GetDateExpired().AsTime()), "the first candidate's end: %v", cs[0].GetDateExpired())
	require.True(t, at(3*time.Minute).Equal(cs[0].GetGrant().GetDateExpired().AsTime()), "its grant's end: %v", cs[0].GetGrant().GetDateExpired())
	require.True(t, at(4*time.Minute).Equal(cs[1].GetDateExpired().AsTime()), "the second candidate's end: %v", cs[1].GetDateExpired())
	require.Nil(t, cs[1].GetGrant())
	require.Equal(t, "key_mismatch", cs[1].GetCode())
	require.Len(t, cs[1].GetEndpoints(), 1)
	require.True(t, at(5*time.Second).Equal(cs[1].GetEndpoints()[0].GetDateObserved().AsTime()), "the candidate's endpoint: %v", cs[1].GetEndpoints()[0].GetDateObserved())
	require.True(t, at(6*time.Second).Equal(cd.Enrollment.GetDateObserved().AsTime()), "the enrolment: %v", cd.Enrollment.GetDateObserved())
	require.Equal(t, "d1", cd.Enrollment.GetDiscoveryId())
	require.True(t, at(7*time.Second).Equal(cd.Clock.GetDateObserved().AsTime()), "the clock: %v", cd.Clock.GetDateObserved())
	require.EqualValues(t, -1500, cd.Clock.GetOffsetMs())

	cb, err := db.CameraBinding.Query().Only(ctx)
	require.NoError(t, err)
	app := cb.AppliedApplication
	require.True(t, at(8*time.Second).Equal(app.GetMedia().GetDateFirstMedia().AsTime()), "the media's first: %v", app.GetMedia().GetDateFirstMedia())
	require.True(t, at(9*time.Second).Equal(app.GetMedia().GetDateLastMedia().AsTime()), "the media's last: %v", app.GetMedia().GetDateLastMedia())
	require.True(t, at(11*time.Second).Equal(app.GetDateDrainCutoff().AsTime()), "the drain's cut-off: %v", app.GetDateDrainCutoff())
	require.True(t, at(12*time.Second).Equal(app.GetDateDrainDeadline().AsTime()), "the drain's deadline: %v", app.GetDateDrainDeadline())
	require.True(t, at(10*time.Second).Equal(app.GetDateApplied().AsTime()), "the rest is as it was")
	require.EqualValues(t, 10, app.GetMedia().GetFrames())

	cj, err := db.CameraJob.Query().Only(ctx)
	require.NoError(t, err)
	o := cj.Observed
	require.True(t, at(13*time.Second).Equal(o.GetDateLiveFirstFrame().AsTime()), "the first live frame: %v", o.GetDateLiveFirstFrame())
	require.True(t, at(14*time.Second).Equal(o.GetDateLiveLastFrame().AsTime()), "the last live frame: %v", o.GetDateLiveLastFrame())
	require.True(t, at(15*time.Second).Equal(o.GetVerified().GetDateObserved().AsTime()), "the verification: %v", o.GetVerified().GetDateObserved())
	p := o.GetProgress()
	require.True(t, at(0).Equal(p.GetDateCreated().AsTime()), "the run's start: %v", p.GetDateCreated())
	require.True(t, at(16*time.Second).Equal(p.GetDateUpdated().AsTime()), "the run's last change: %v", p.GetDateUpdated())
	require.Len(t, p.GetInspection().GetDevice().GetEvidence().GetItems(), 1)
	require.True(t, at(17*time.Second).Equal(p.GetInspection().GetDevice().GetEvidence().GetItems()[0].GetDateOccurred().AsTime()), "the device's evidence")
	require.True(t, at(18*time.Second).Equal(p.GetInspection().GetCurrent().GetDateObserved().AsTime()), "the current state")
	require.True(t, at(19*time.Second).Equal(p.GetBinding().GetDateDeployed().AsTime()), "the deployment")
	require.True(t, at(20*time.Second).Equal(p.GetBinding().GetDateCommitted().AsTime()), "the commit")
	require.Len(t, p.GetEvents().GetItems(), 1)
	require.True(t, at(21*time.Second).Equal(p.GetEvents().GetItems()[0].GetDateOccurred().AsTime()), "the event")
	require.EqualValues(t, 4, p.GetVersion())

	held := func() []string {
		var out []string
		for _, q := range []string{
			`SELECT "quarantine" FROM "device"`,
			`SELECT "factory_tls" FROM "cameradevice"`,
			`SELECT "transport" FROM "cameradevice"`,
			`SELECT "enrollment" FROM "cameradevice"`,
			`SELECT "clock" FROM "cameradevice"`,
			`SELECT "applied_application" FROM "camerabinding"`,
			`SELECT "observed" FROM "camerajob"`,
		} {
			var v string
			require.NoError(t, s.Db.QueryRowContext(ctx, q).Scan(&v), q)
			require.NotRegexp(t, `"date[A-Za-z]*(Expires|Ends)"|"(date|at|[a-zA-Z]+At|drainCutoff|drainDeadline)"`, v, "an old name is left: %s", q)
			out = append(out, v)
		}

		return out
	}
	carried := held()
	require.NoError(t, Migrate(ctx, s))
	require.Equal(t, carried, held(), "the second migration changes nothing")
}

func TestMigrateCarriesRenamedMembers(t *testing.T) {
	ctx := context.Background()
	requireMigrateCarriesRenamedMembers(t, ctx, sqliteServer(t, ctx), sqliteDb)
}
