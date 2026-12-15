// Package web embeds the browser UI so the gateway ships as one binary.
package web

import "embed"

// FS holds the static UI files served at "/".
//
//go:embed *.html *.js *.css *.svg
var FS embed.FS
