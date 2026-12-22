package server

import (
	"net/http"

	"github.com/Vovadinamik8913/raft/internal/controller"
	node "github.com/Vovadinamik8913/raft/internal/core"
	"github.com/gin-gonic/gin"
)

func newRouter(n *node.RaftNode) http.Handler {
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery())
	ctrl := controller.New(n)
	router.GET("/status", ctrl.Status)
	router.GET("/show_log", ctrl.ShowLog)
	router.POST("/add_entries", ctrl.AddEntries)
	router.POST("/request_vote", ctrl.RequestVote)
	router.POST("/append_entries", ctrl.AppendEntries)
	router.POST("/query", ctrl.PostQuery)
	router.POST("/cas", ctrl.PostCAS)
	router.POST("/lock", ctrl.PostLock)
	router.POST("/lock/renew", ctrl.PostLockRenew)
	router.DELETE("/lock", ctrl.DeleteLock)
	router.GET("/lock", ctrl.GetLock)
	router.GET("/query", ctrl.GetQuery)
	router.GET("/log", ctrl.KVLog)
	router.GET("/openapi.json", openAPI)
	router.GET("/docs", swaggerUI)
	return router
}
