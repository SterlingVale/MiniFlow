// Package web embeds the console static assets into the binary.
package web

import "embed"

// Static contains index.html / app.js / style.css under the static/ directory.
//
//go:embed static/*
var Static embed.FS
