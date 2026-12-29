package main

import "testing"

func TestBenchmarkIsolation(t *testing.T) {
	const test = "postgres://bench:synthetic@127.0.0.1:5432/pulseim_test?sslmode=disable"
	cases := []struct {
		name, addr, dsn, expected string
		ok                        bool
	}{
		{"memory", "127.0.0.1:0", "", "", true},
		{"postgres", "127.0.0.1:8080", test, test, true},
		{"ipv6", "[::1]:8080", test, test, true},
		{"external listener", "0.0.0.0:8080", "", "", false},
		{"dns listener", "localhost:8080", "", "", false},
		{"mismatch", "127.0.0.1:8080", test, "", false},
		{"dev database", "127.0.0.1:8080", "postgres://a:b@127.0.0.1:5432/pulseim", "postgres://a:b@127.0.0.1:5432/pulseim", false},
		{"remote db", "127.0.0.1:8080", "postgres://a:b@192.0.2.1:5432/pulseim_test", "postgres://a:b@192.0.2.1:5432/pulseim_test", false},
		{"host override", "127.0.0.1:8080", test + "&host=192.0.2.1", test + "&host=192.0.2.1", false},
		{"database override", "127.0.0.1:8080", test + "&dbname=pulseim", test + "&dbname=pulseim", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := validateBenchmark(c.addr, c.dsn, c.expected); (err == nil) != c.ok {
				t.Fatal(err)
			}
		})
	}
}

func TestMQBenchmarkIsolation(t *testing.T) {
	const broker = "amqp://pulseim:synthetic@127.0.0.1:5672/"
	for _, c := range []struct {
		raw, test, queue string
		ok               bool
	}{
		{broker, broker, "pulseim.bench.abcdef123", true},
		{broker, "", "pulseim.bench.abcdef123", false},
		{broker, broker, "pulseim.messages.v1", false},
		{broker, broker, "pulseim.bench.short", false},
		{"amqp://u:p@192.0.2.1:5672/", "amqp://u:p@192.0.2.1:5672/", "pulseim.bench.abcdef123", false},
	} {
		if e := validateMQBenchmark(c.raw, c.test, c.queue); (e == nil) != c.ok {
			t.Fatal(c.queue, e)
		}
	}
}
