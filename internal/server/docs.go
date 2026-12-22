package server

import (
	_ "embed"
	"net/http"

	"github.com/gin-gonic/gin"
)

//go:embed openapi.json
var openAPISpec []byte

func openAPI(c *gin.Context) { c.Data(http.StatusOK, "application/json; charset=utf-8", openAPISpec) }

// Подключение Swagger UI: https://swagger.io/docs/open-source-tools/swagger-ui/usage/installation/
func swaggerUI(c *gin.Context) {
	c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(`<!DOCTYPE html>
<html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Raft KV — Swagger UI</title>
<link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5.32.0/swagger-ui.css">
</head><body><div id="swagger-ui"></div>
<script src="https://unpkg.com/swagger-ui-dist@5.32.0/swagger-ui-bundle.js" crossorigin="anonymous"></script>
<script>window.onload = function() { SwaggerUIBundle({url: '/openapi.json', dom_id: '#swagger-ui', validatorUrl: null}); };</script>
</body></html>`))
}
