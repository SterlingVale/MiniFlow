// Package migrations embeds the SQL schema migrations so that every binary
// (master / console / bench) can run them without shipping loose files.
package migrations

import "embed"

// FS contains all *.sql migrations in lexical order.
//
//go:embed *.sql
var FS embed.FS
