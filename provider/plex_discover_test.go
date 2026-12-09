package provider

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func TestDiscoverItemIDFromPlexGUID(t *testing.T) {
	tests := []struct {
		name string
		item plexItem
		want string
	}{
		{
			name: "modern movie GUID",
			item: plexItem{
				RatingKey: "10",
				Type:      "movie",
				Title:     "Heat",
				GUID:      "plex://movie/5d776825880197001ec9038e",
				GUIDs:     []plexGUID{{ID: "imdb://tt0113277"}},
			},
			want: "5d776825880197001ec9038e",
		},
		{
			name: "modern episode GUID",
			item: plexItem{
				RatingKey:       "21005",
				Type:            "episode",
				Title:           "Panic Attack",
				GrandparentGUID: "plex://show/668d2e1b33742d001f000001",
				GUID:            "plex://episode/68a1b2c3d4e5f67890123456",
				GUIDs:           []plexGUID{{ID: "imdb://tt40729212"}, {ID: "tmdb://7784666"}, {ID: "tvdb://11894495"}},
			},
			want: "68a1b2c3d4e5f67890123456",
		},
		{
			name: "modern episode GUID strips query string",
			item: plexItem{
				RatingKey: "21005",
				Type:      "episode",
				GUID:      "PLEX://episode/68a1b2c3d4e5f67890123456?lang=en",
			},
			want: "68a1b2c3d4e5f67890123456",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var matchCalls int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				matchCalls++
				http.Error(w, "unexpected metadata lookup", http.StatusBadRequest)
			}))
			defer server.Close()

			s := NewServer(server.Client())
			s.metadataBase = server.URL
			account := plexAccount{token: "plex-tv-token"}

			got, err := s.discoverItemID(t.Context(), account, tc.item)
			if err != nil {
				t.Fatalf("discoverItemID() error = %v, want nil", err)
			}
			if got != tc.want {
				t.Fatalf("discoverItemID() = %q, want %q", got, tc.want)
			}
			if matchCalls != 0 {
				t.Fatalf("metadata matches requests = %d, want 0 for native plex:// GUID", matchCalls)
			}
		})
	}
}

func TestDiscoverItemIDFallbackMatchParams(t *testing.T) {
	tests := []struct {
		name      string
		item      plexItem
		response  string
		wantID    string
		wantQuery map[string]string
	}{
		{
			name: "episode includes title and grandparent context",
			item: plexItem{
				RatingKey:        "21005",
				Type:             "episode",
				Title:            "Panic Attack",
				GrandparentTitle: "Dexter: Resurrection",
				GrandparentGUID:  "plex://show/668d2e1b33742d001f000001",
				ParentIndex:      2,
				Index:            6,
				GUID:             "local://21005",
				GUIDs:            []plexGUID{{ID: "imdb://tt40729212"}},
			},
			response: `{"MediaContainer":{"Metadata":[{"ratingKey":"discover-ep-21005","type":"episode","guid":"plex://episode/discover-ep-21005","Guid":[{"id":"imdb://tt40729212"}]}]}}`,
			wantID:   "discover-ep-21005",
			wantQuery: map[string]string{
				"type":             "4",
				"guid":             "imdb://tt40729212",
				"includeGuids":     "1",
				"title":            "Panic Attack",
				"grandparentTitle": "Dexter: Resurrection",
				"grandparentGuid":  "plex://show/668d2e1b33742d001f000001",
				"parentIndex":      "2",
				"index":            "6",
			},
		},
		{
			name: "legacy TVDB episode derives grandparent and season episode indices",
			item: plexItem{
				RatingKey:        "300",
				Type:             "episode",
				Title:            "Winter Is Coming",
				GrandparentTitle: "Game of Thrones",
				GUID:             "com.plexapp.agents.thetvdb://121361/1/1?lang=en",
			},
			response: `{"MediaContainer":{"Metadata":[{"ratingKey":"discover-got-s1e1","type":"episode","guid":"tvdb://121361","Guid":[{"id":"tvdb://121361"}]}]}}`,
			wantID:   "discover-got-s1e1",
			wantQuery: map[string]string{
				"type":             "4",
				"guid":             "tvdb://121361",
				"includeGuids":     "1",
				"title":            "Winter Is Coming",
				"grandparentTitle": "Game of Thrones",
				"grandparentGuid":  "tvdb://121361",
				"parentIndex":      "1",
				"index":            "1",
			},
		},
		{
			name: "movie includes title and year",
			item: plexItem{
				RatingKey: "10",
				Type:      "movie",
				Title:     "Heat",
				Year:      1995,
				GUID:      "com.plexapp.agents.imdb://tt0113277?lang=en",
			},
			response: `{"MediaContainer":{"Metadata":[{"ratingKey":"discover-heat","type":"movie","guid":"imdb://tt0113277","Guid":[{"id":"imdb://tt0113277"}]}]}}`,
			wantID:   "discover-heat",
			wantQuery: map[string]string{
				"type":         "1",
				"guid":         "imdb://tt0113277",
				"includeGuids": "1",
				"title":        "Heat",
				"year":         "1995",
			},
		},
		{
			name: "mismatched plex GUID kind falls back to metadata lookup",
			item: plexItem{
				RatingKey: "21005",
				Type:      "episode",
				Title:     "Panic Attack",
				GUID:      "plex://show/wrong-kind",
				GUIDs:     []plexGUID{{ID: "tvdb://11894495"}},
			},
			response: `{"MediaContainer":{"Metadata":[{"ratingKey":"discover-ep-fallback","type":"episode","Guid":[{"id":"tvdb://11894495"}]}]}}`,
			wantID:   "discover-ep-fallback",
			wantQuery: map[string]string{
				"type":         "4",
				"guid":         "tvdb://11894495",
				"includeGuids": "1",
				"title":        "Panic Attack",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotQuery url.Values
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/library/metadata/matches" {
					http.NotFound(w, r)
					return
				}
				gotQuery = r.URL.Query()
				if gotQuery.Get("title") == "" && gotQuery.Get("grandparentGuid") == "" {
					http.Error(w, `{"Error":{"error":"Bad Request","message":"Missing required param filename, plexHash, grandparent guid or title!","statusCode":400}}`, http.StatusBadRequest)
					return
				}
				writeJSON(w, tc.response)
			}))
			defer server.Close()

			s := NewServer(server.Client())
			s.metadataBase = server.URL
			account := plexAccount{token: "plex-tv-token"}

			got, err := s.discoverItemID(t.Context(), account, tc.item)
			if err != nil {
				t.Fatalf("discoverItemID() error = %v, want nil", err)
			}
			if got != tc.wantID {
				t.Fatalf("discoverItemID() = %q, want %q", got, tc.wantID)
			}
			for key, want := range tc.wantQuery {
				if actual := gotQuery.Get(key); actual != want {
					t.Errorf("query %q = %q, want %q (all params: %v)", key, actual, want, gotQuery)
				}
			}
		})
	}
}

func TestDiscoverItemIDFallbackRequiresExternalIDMatch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, `{"MediaContainer":{"Metadata":[{"ratingKey":"wrong-ep","type":"episode","title":"Panic Attack","Guid":[{"id":"imdb://tt99999999"}]}]}}`)
	}))
	defer server.Close()

	s := NewServer(server.Client())
	s.metadataBase = server.URL
	item := plexItem{
		RatingKey:        "21005",
		Type:             "episode",
		Title:            "Panic Attack",
		GrandparentTitle: "Dexter: Resurrection",
		GUID:             "local://21005",
		GUIDs:            []plexGUID{{ID: "imdb://tt40729212"}},
	}

	if got, err := s.discoverItemID(t.Context(), plexAccount{token: "plex-tv-token"}, item); err == nil {
		t.Fatalf("discoverItemID() = %q, nil; want error when candidate external IDs do not match", got)
	}
}
