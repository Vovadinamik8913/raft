package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/Vovadinamik8913/raft/internal/config"
	node "github.com/Vovadinamik8913/raft/internal/core"
	"github.com/Vovadinamik8913/raft/internal/server"
	"github.com/rs/zerolog/log"
)

func Run(parent context.Context, cfg config.Config) error {
	if cfg.Advertise == "" {
		cfg.Advertise = "http://localhost:" + cfg.Port
	}
	n, err := node.NewRaftNode(cfg.ID, cfg.Peers, cfg.Advertise)
	if err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}
	srv := server.New(cfg.Port, n)
	ctx, cancel := context.WithCancel(parent)
	defer cancel()

	raftDone := make(chan error, 1)
	go func() {
		err := n.Run(ctx)
		if err != nil {
			err = fmt.Errorf("raft stopped: %w", err)
			cancel()
		}
		raftDone <- err
	}()

	serverDone := make(chan error, 1)
	go func() {
		err := server.Serve(srv)
		if err != nil {
			cancel()
		}
		serverDone <- err
	}()

	<-ctx.Done()
	log.Info().Msg("shutting down")
	shutdownErr := shutdownServer(srv)
	raftErr := <-raftDone
	serverErr := <-serverDone
	return errors.Join(raftErr, serverErr, shutdownErr)
}
