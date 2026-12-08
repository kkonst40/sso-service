package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kkonst40/sso-service/internal/app"
	"github.com/kkonst40/sso-service/internal/config"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Config loading error: %v", err.Error())
	}

	log.Println("Config loaded")

	application, err := app.New(cfg)
	if err != nil {
		log.Fatalf("App creating error: %v", err.Error())
	}

	log.Println("App initialized")

	appCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- application.Run()
	}()

	exitCode := 0
	runFinished := false

	select {
	case <-appCtx.Done():
		log.Println("Application shutdown started")
	case err := <-runErrCh:
		runFinished = true
		if err != nil {
			log.Printf("App running error: %v", err)
			exitCode = 1
		}
	}

	// Restore default signal handling so a second signal can force exit
	// if the graceful shutdown hangs.
	stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	application.Shutdown(shutdownCtx)

	if !runFinished {
		select {
		case err := <-runErrCh:
			if err != nil {
				log.Printf("App running error: %v", err)
				exitCode = 1
			}
		case <-shutdownCtx.Done():
			log.Printf("Application shutdown timeout: %v", shutdownCtx.Err())
			exitCode = 1
		}
	}

	log.Println("Application shutdown finished")

	if exitCode != 0 {
		os.Exit(exitCode)
	}
}
