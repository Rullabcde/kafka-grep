package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
)

const usage = `pemakaian:
  kg <topic> <id>             cari pesan berdasarkan ID
  kg <topic> <teks> -t        cari teks, /regex/, atau value.x == "y"
  kg serve                    web UI dan indexer
  kg status                   status index

  -f field        field ID (default dari config, atau "id")
  -s 6h           hanya pesan sejak: 1d, 12h, 30m, RFC3339, unix
  -n jumlah       maksimal hasil (default 1 untuk ID, 50 untuk -t)
  -i              abaikan huruf besar kecil (dengan -t)
  --from-offset n mulai dari offset
  --json          NDJSON (otomatis jika di-pipe)
  --config path   file config

<topic> boleh daftar dipisah koma atau /regex/.`

type Command struct {
	Name                      string // serve | status | search
	Topic, Term, Field, Since string
	ConfigPath                string
	Text, IgnoreCase, JSON    bool
	Limit                     int
	FromOffset                int64
}

func parseArgs(args []string) (Command, error) {
	c := Command{Name: "search"}
	fs := flag.NewFlagSet("kg", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.BoolVar(&c.Text, "t", false, "")
	fs.StringVar(&c.Field, "f", "", "")
	fs.StringVar(&c.Since, "s", "", "")
	fs.IntVar(&c.Limit, "n", 0, "")
	fs.BoolVar(&c.IgnoreCase, "i", false, "")
	fs.Int64Var(&c.FromOffset, "from-offset", 0, "")
	fs.BoolVar(&c.JSON, "json", false, "")
	fs.StringVar(&c.ConfigPath, "config", "", "")

	// Everything after -- is positional, and can never be a subcommand.
	var literal []string
	if i := slices.Index(args, "--"); i >= 0 {
		args, literal = args[:i], args[i+1:]
	}
	fail := func(msg string) (Command, error) { return c, fmt.Errorf("%s\n\n%s", msg, usage) }
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return c, errors.New(usage)
			}
			return fail(err.Error())
		}
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		args = fs.Args()[1:]
	}
	if len(pos) > 0 && (pos[0] == "serve" || pos[0] == "status") {
		if len(pos)+len(literal) != 1 {
			return fail(pos[0] + " tidak menerima argumen")
		}
		c.Name = pos[0]
		return c, nil
	}
	pos = append(pos, literal...)
	if len(pos) != 2 {
		return fail("butuh dua argumen: kg <topic> <id>")
	}
	c.Topic, c.Term = pos[0], pos[1]
	if c.IgnoreCase && !c.Text {
		return fail("-i hanya berlaku dengan -t")
	}
	limitSet := false
	fs.Visit(func(f *flag.Flag) { limitSet = limitSet || f.Name == "n" })
	if !limitSet {
		c.Limit = 1
		if c.Text {
			c.Limit = 50
		}
	}
	return c, nil
}
