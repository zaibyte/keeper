package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"g.tesamc.com/IT/keeper/server"
	"g.tesamc.com/IT/zaipkg/xerrors"

	scfg "g.tesamc.com/IT/keeper/server/config"
	"g.tesamc.com/IT/zaipkg/config"
	"g.tesamc.com/IT/zaipkg/xlog"
)

const _appName = "zai-keeper"

func main() {

	config.Init(_appName)

	var cfg scfg.Config
	config.Load(&cfg)
	err := cfg.Validate()
	if err != nil {
		log.Fatalln(err)
	}
	err = cfg.Adjust()
	if err != nil {
		log.Fatalln(err)
	}

	_, err = cfg.App.Log.MakeLogger(_appName)
	if err != nil {
		log.Fatal(err)
	}

	defer func() {
		beforeExit()
	}()

	ctx, cancel := context.WithCancel(context.Background())

	svr, err := server.Create(ctx, &cfg)
	if err != nil {
		xlog.Fatal(xerrors.WithMessage(err, "create server failed").Error())
	}

	sc := make(chan os.Signal, 1)
	signal.Notify(sc,
		syscall.SIGHUP,
		syscall.SIGINT,
		syscall.SIGTERM,
		syscall.SIGQUIT)

	var sig os.Signal
	go func() {
		sig = <-sc
		cancel()
	}()

	if err := svr.Run(); err != nil {
		xlog.Fatal(xerrors.WithMessage(err, "run server failed").Error())
	}

	<-ctx.Done()
	xlog.Infof("got signal to exit: %s", sig.String())

	svr.Close()
	switch sig {
	case syscall.SIGTERM:
		beforeExit()
		os.Exit(0)
	default:
		beforeExit()
		os.Exit(1)
	}
}

func beforeExit() {
	_ = xlog.Sync()
	_ = xlog.Close()
}
