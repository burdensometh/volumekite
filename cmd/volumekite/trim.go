package main

import (
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"volumekite/attach"
)

func trim(args []string, out, diagnostics io.Writer) error {
	f := flag.NewFlagSet("trim", flag.ContinueOnError)
	f.SetOutput(diagnostics)
	var server serverFlags
	server.attach(f)
	sessionPath := f.String("session", "", "attachment session JSON")
	offset := f.Int64("offset", 0, "first byte of the trim range")
	length := f.Int64("length", 0, "number of bytes to trim (whole interior blocks are released)")
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 || *sessionPath == "" || *offset < 0 || *length <= 0 {
		return errors.New("trim requires -session, a nonnegative -offset and a positive -length")
	}
	session, err := loadSession(*sessionPath)
	if err != nil {
		return err
	}
	client, err := server.client()
	if err != nil {
		return err
	}
	defer client.close()
	query := url.Values{
		"offset": []string{strconv.FormatInt(*offset, 10)},
		"length": []string{strconv.FormatInt(*length, 10)},
	}
	cred := session.credential()
	resp, err := client.request(http.MethodPost,
		"/v1/volumes/"+session.Volume+"/trim", query, nil, "", &cred)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return err
	}
	if len(payload) > maxResponse {
		return errors.New("server returned an oversized trim response")
	}
	var receipt attach.TrimReceipt
	if err := json.Unmarshal(payload, &receipt); err != nil {
		return err
	}
	if receipt.Volume != session.Volume {
		return errors.New("trim receipt volume disagrees with the session")
	}
	return printJSON(out, receipt)
}
