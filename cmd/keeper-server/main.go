package main

import (
	"context"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"syscall"

	scfg "g.tesamc.com/IT/keeper/pkg/config"
	"g.tesamc.com/IT/keeper/server"
	"g.tesamc.com/IT/zaipkg/app"
	"g.tesamc.com/IT/zaipkg/config"
	_ "g.tesamc.com/IT/zaipkg/grpcutil/compression/lz4"
	"g.tesamc.com/IT/zaipkg/xerrors"
	"g.tesamc.com/IT/zaipkg/xlog"
	"g.tesamc.com/IT/zaipkg/xruntime"
	"g.tesamc.com/IT/zaipkg/xtime/hlc"
	"g.tesamc.com/IT/zaipkg/xtime/hlc/mhlc"
	"g.tesamc.com/IT/zaipkg/xtime/systimemon"

	"github.com/templexxx/tsc"
)

const _appName = "zai-keeper"

func main() {

	xruntime.AutoGOMAXPROCS()

	config.Init(_appName)

	var cfg scfg.Config
	config.Load(&cfg)

	_, err := cfg.App.Log.MakeLogger(_appName)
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

	tsc.AllowUnstableFreq()
	tsc.ResetEnabled(true)

	rand.Seed(tsc.UnixNano())

	go systimemon.StartMonitor(ctx, tsc.UnixNano, func() {
		xlog.Error("system time jumps backward")
		server.TimeJumpBackCounter.Inc()
	})

	go app.TimeCalibrateLoop(ctx, cfg.App.TimeCalibrateInterval.Duration)

	mh := mhlc.New()
	hlc.InitGlobalHLC(mh)

	if err = svr.Run(); err != nil {
		svr.Close()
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
