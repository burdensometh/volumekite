package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"

	"volumekite/attach"
	"volumekite/ledger"
)

// snapshotCommand performs one snapshot lifecycle step: create, list, delete,
// attach, detach. Snapshot reads use snapshot-read so a read (and its output
// file) is never confused with a control operation.
func snapshotCommand(args []string, out, diagnostics io.Writer) error {
	f := flag.NewFlagSet("snapshot", flag.ContinueOnError)
	f.SetOutput(diagnostics)
	var server serverFlags
	server.attach(f)
	action := f.String("action", "create", "create, list, delete, attach, or detach")
	volume := f.String("volume", "", "source volume ID")
	name := f.String("name", "", "snapshot name")
	node := f.String("node", "", "reader node for attach")
	sessionPath := f.String("session", "", "attachment session output for attach")
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 || !ledger.ValidDeviceID(*volume) {
		return errors.New("snapshot requires a valid -volume and no positional arguments")
	}
	client, err := server.client()
	if err != nil {
		return err
	}
	defer client.close()
	base := "/v1/volumes/" + *volume + "/snapshots"
	switch *action {
	case "create":
		if !ledger.ValidName(*name) {
			return errors.New("create requires a valid -name")
		}
		var result ledger.Snapshot
		if err := client.json(http.MethodPut, base+"/"+*name, map[string]string{"name": *name}, &result); err != nil {
			return err
		}
		return printJSON(out, result)
	case "list":
		var result []ledger.Snapshot
		if err := client.json(http.MethodGet, base, nil, &result); err != nil {
			return err
		}
		return printJSON(out, result)
	case "delete":
		if !ledger.ValidName(*name) {
			return errors.New("delete requires a valid -name")
		}
		var result ledger.Snapshot
		if err := client.json(http.MethodDelete, base+"/"+*name, nil, &result); err != nil {
			return err
		}
		return printJSON(out, result)
	case "attach":
		if !ledger.ValidName(*name) || !ledger.ValidName(*node) || *sessionPath == "" {
			return errors.New("attach requires -name, -node and -session")
		}
		var result ledger.SnapshotAttachment
		if err := client.json(http.MethodPost, base+"/"+*name+"/attach", map[string]string{"node": *node}, &result); err != nil {
			return err
		}
		temp, err := stagedOutput(*sessionPath)
		if err != nil {
			return err
		}
		defer temp.Close()
		defer os.Remove(temp.Name())
		record := sessionFile{
			Volume: result.Volume, Node: result.Node, Epoch: result.Epoch,
			Token: result.Token, AttachKey: result.AttachKey,
		}
		if err := printJSON(temp, record); err != nil {
			return err
		}
		if err := publishOutput(temp, *sessionPath); err != nil {
			return err
		}
		return printJSON(out, result)
	case "detach":
		if !ledger.ValidName(*name) {
			return errors.New("detach requires -name")
		}
		// Detach reads the credential from -session to avoid passing it on a
		// command line, where it would be visible to other processes.
		if *sessionPath == "" {
			return errors.New("detach requires -session")
		}
		session, err := loadSession(*sessionPath)
		if err != nil {
			return err
		}
		input := map[string]any{"node": session.Node, "epoch": session.Epoch, "token": session.Token}
		if err := client.json(http.MethodPost, base+"/"+*name+"/detach", input, nil); err != nil {
			return err
		}
		fmt.Fprintln(out, "detached")
		return nil
	default:
		return errors.New("unknown snapshot -action")
	}
}

// snapshotReadCommand reads a byte range from an attached snapshot into a file,
// publishing the output only after the whole range succeeds.
func snapshotReadCommand(args []string, out, diagnostics io.Writer) error {
	f := flag.NewFlagSet("snapshot-read", flag.ContinueOnError)
	f.SetOutput(diagnostics)
	var server serverFlags
	server.attach(f)
	sessionPath := f.String("session", "", "snapshot attachment session JSON")
	name := f.String("name", "", "snapshot name")
	file := f.String("file", "", "regular output file")
	offset := f.Int64("offset", 0, "starting byte offset")
	length := f.Int64("length", -1, "number of bytes to read")
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 || *sessionPath == "" || *file == "" || !ledger.ValidName(*name) || *offset < 0 || *length < 0 {
		return errors.New("snapshot-read requires -session, -name, -file, a nonnegative -offset and -length")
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
	temp, err := stagedOutput(*file)
	if err != nil {
		return err
	}
	defer temp.Close()
	defer os.Remove(temp.Name())
	hash := sha256.New()
	dest := io.MultiWriter(temp, hash)
	base := "/v1/volumes/" + session.Volume + "/snapshots/" + *name + "/data"
	for done := int64(0); done < *length; {
		chunk := min(int64(attach.MaxTransfer), *length-done)
		data, err := client.rawRead(base, session, *offset+done, chunk)
		if err != nil {
			return err
		}
		if _, err := dest.Write(data); err != nil {
			return err
		}
		done += chunk
	}
	if err := publishOutput(temp, *file); err != nil {
		return err
	}
	return printJSON(out, transferReceipt{
		Volume: session.Volume, Offset: *offset, Bytes: *length, SHA256: hex.EncodeToString(hash.Sum(nil)),
	})
}

func (c *controlClient) rawRead(path string, session sessionFile, offset, length int64) ([]byte, error) {
	query := url.Values{
		"offset": []string{strconv.FormatInt(offset, 10)},
		"length": []string{strconv.FormatInt(length, 10)},
	}
	a := session.credential()
	resp, err := c.request(http.MethodGet, path, query, nil, "", &a)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, length+1))
	if err != nil {
		return nil, err
	}
	if int64(len(payload)) != length {
		return nil, errors.New("controller returned an unexpected length")
	}
	return payload, nil
}
