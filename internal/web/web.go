package web

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed static/*
var assets embed.FS

func Handler() http.Handler {
	if _, err := fs.Stat(assets, "static/dist/index.html"); err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "Frontend not built: run npm ci and npm run build in frontend/, then restart PulseIM.", http.StatusServiceUnavailable)
		})
	}
	root, err := fs.Sub(assets, "static/dist")
	if err != nil {
		panic(err)
	}
	return http.FileServer(http.FS(root))
}
