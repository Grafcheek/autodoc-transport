package main

import (
	"embed"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Спецификация OpenAPI и файлы Swagger UI встроены в программу, поэтому страница /docs работает без интернета.
//
//go:embed openapi/*.yaml swagger-ui/swagger-ui.css swagger-ui/swagger-ui-bundle.js
var docsFiles embed.FS

const docsPage = `<!DOCTYPE html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <title>%s – Swagger UI</title>
  <link rel="stylesheet" href="/swagger-ui/swagger-ui.css">
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="/swagger-ui/swagger-ui-bundle.js"></script>
  <script>SwaggerUIBundle({ url: "/openapi.yaml", dom_id: "#swagger-ui" });</script>
</body>
</html>`

func registerDocs(mux *http.ServeMux, title string) {
	spec, err := docsFiles.ReadFile(specPath)
	if err != nil {
		logger.Fatalf("ERROR %v", err)
	}
	mux.HandleFunc("GET /docs", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprintf(w, docsPage, title)
	})
	mux.HandleFunc("GET /openapi.yaml", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
		w.Write(spec)
	})
	mux.Handle("GET /swagger-ui/", http.FileServerFS(docsFiles))
}

// timestampWriter добавляет к каждой строке журнала дату и время.
type timestampWriter struct{ out io.Writer }

func (t *timestampWriter) Write(p []byte) (int, error) {
	stamp := time.Now().Format("2006-01-02 15:04:05,000 ")
	if _, err := io.WriteString(t.out, stamp); err != nil {
		return 0, err
	}
	return t.out.Write(p)
}
