//go:build imageequiv

package config

import (
	"bytes"
	"context"
	"maps"
	"sync"
	"testing"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/imagetest"
)

// The image-equivalence tests run the Java image's scripts live (imagetest, Docker required:
// a missing Docker fails them) on every case of testdata/image and compare with
// RenderImageConfig. Run them with `make image-equivalence`.

var (
	liveOnce   sync.Once
	liveRunner *imagetest.Runner
	liveEnv    map[string]string // the container's own environment (HOME, PATH, HOSTNAME)
	liveErr    error
)

// imageRunner pulls the pinned image once and returns the runner and the container's own
// environment.
func imageRunner(t *testing.T) (*imagetest.Runner, map[string]string) {
	t.Helper()
	liveOnce.Do(func() {
		ctx := context.Background()
		if liveRunner, liveErr = imagetest.NewRunner(javaImageDir); liveErr != nil {
			return
		}
		if liveErr = imagetest.Pull(ctx); liveErr != nil {
			return
		}
		liveEnv, liveErr = imagetest.ContainerEnv(ctx)
	})
	if liveErr != nil {
		t.Fatalf("the image-equivalence tests need Docker: %v", liveErr)
	}
	return liveRunner, liveEnv
}

// liveImageCases renders every case in the container once, in parallel subtests of t, and
// calls check with the case and the live Java output.
func liveImageCases(t *testing.T, check func(t *testing.T, c imageCase, java []byte)) {
	r, _ := imageRunner(t)
	for _, c := range readImageCases(t) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			java, err := r.Render(t.Context(), c.env)
			if err != nil {
				t.Fatalf("Java scripts: %v", err)
			}
			check(t, c, java)
		})
	}
}

func TestImageEquivalence_bytes(t *testing.T) {
	template := readJavaTemplate(t)
	liveImageCases(t, func(t *testing.T, c imageCase, java []byte) {
		got, err := RenderImageConfig(template, mapEnv(c.env))
		if err != nil {
			t.Fatalf("RenderImageConfig: %v", err)
		}
		if !bytes.Equal(got, java) {
			t.Errorf("RenderImageConfig differs from the Java scripts at %s", lineDiff(got, java))
		}
		if !bytes.Equal(c.out, java) {
			t.Errorf("the committed %s.out is stale (rerun the capture tool) at %s", c.name, lineDiff(c.out, java))
		}
	})
}

func TestImageEquivalence_trees(t *testing.T) {
	template := readJavaTemplate(t)
	r, container := imageRunner(t)
	liveImageCases(t, func(t *testing.T, c imageCase, java []byte) {
		got, err := RenderImageConfig(template, mapEnv(c.env))
		if err != nil {
			t.Fatalf("RenderImageConfig: %v", err)
		}
		// The environment the Java server substitutes with: the container's own, the ENV
		// block over it, the case over both.
		env := maps.Clone(container)
		maps.Copy(env, r.Env())
		maps.Copy(env, c.env)
		goRoot, goErr := loadRendered(got, env)
		javaRoot, javaErr := loadRendered(java, env)
		if goErr != nil || javaErr != nil {
			if errText(goErr) != errText(javaErr) {
				t.Fatalf("errors differ:\n  Go: %v\nJava: %v", goErr, javaErr)
			}
			if _, ok := unparsedImageCases[c.name]; !ok {
				t.Fatalf("not listed in unparsedImageCases, but neither side loads: %v", goErr)
			}
			return
		}
		if diff := treeDiff(goRoot, javaRoot); diff != "" {
			t.Error(diff)
		}
	})
}
