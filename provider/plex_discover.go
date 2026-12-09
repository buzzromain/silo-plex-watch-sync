package provider

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	plexDefaultDiscoverBaseURL  = "https://discover.provider.plex.tv"
	plexDefaultCommunityBaseURL = "https://community.plex.tv/api"
	plexDefaultMetadataBaseURL  = "https://metadata.provider.plex.tv"
	// Silo instance-state values are capped at 256 KiB. Keep a margin below
	// the host limit for the JSON envelope.
	discoverJournalLimit = 240 << 10
)

var errDiscoverJournalFull = errors.New("the Discover journal is full")

type discoverJournal struct {
	Pending   map[string]discoverOperation `json:"pending"`
	Completed map[string]int64             `json:"completed"`
}
type discoverOperation struct {
	EventID    string   `json:"event_id"`
	MediaKey   string   `json:"media_key"`
	StartedAt  int64    `json:"started_at"`
	ExpectedAt int64    `json:"expected_at"`
	Baseline   []string `json:"baseline"`
	ActivityID string   `json:"activity_id,omitempty"`
	Triggered  bool     `json:"triggered,omitempty"`
	// TriggeredAt is when the Discover scrobble was sent. Terminal marks an
	// operation whose activity never became uniquely identifiable; it is kept
	// so redelivery cannot send a second Discover scrobble.
	TriggeredAt int64 `json:"triggered_at,omitempty"`
	Terminal    bool  `json:"terminal,omitempty"`
	// RemoteTriggeredAt is plex.tv's own clock (HTTP Date header) when the
	// Discover scrobble was accepted. Activity matching uses it so host clock
	// skew cannot push the new activity outside the match window.
	RemoteTriggeredAt int64 `json:"remote_triggered_at,omitempty"`
}

// discoverPendingTimeout bounds how long an unidentified Discover activity is
// retried. plex.tv history is eventually consistent but an activity that is
// still missing or ambiguous after this window will not converge on its own.
const discoverPendingTimeout = time.Hour

// triggerTime returns the host-clock timestamp of the scrobble, or the operation
// start time for journal entries written before trigger timestamps were saved.
func (op discoverOperation) triggerTime() int64 {
	if op.TriggeredAt > 0 {
		return op.TriggeredAt
	}
	return op.StartedAt
}

// matchTime prefers plex.tv's clock when the response included a Date header.
func (op discoverOperation) matchTime() int64 {
	if op.RemoteTriggeredAt > 0 {
		return op.RemoteTriggeredAt
	}
	return op.triggerTime()
}

// errDiscoverManualReview is permanent: retrying cannot date the activity and
// sending another Discover scrobble could create a second Plex.tv entry.
var errDiscoverManualReview = errors.New("plex.tv watch history activity could not be identified; manual review required")

func (s *Server) writeDiscover(ctx context.Context, a plexAccount, item plexItem, want time.Time) error {
	if s.host() == nil {
		return errors.New("host encrypted retry journal unavailable")
	}
	key := discoverStateKey(a)
	state, err := s.readDiscoverJournal(ctx, key)
	if err != nil {
		return err
	}
	sig := fmt.Sprintf("%s:%d", item.RatingKey, want.Unix())
	if state.Completed == nil {
		state.Completed = map[string]int64{}
	}
	if _, ok := state.Completed[sig]; ok {
		return nil
	}
	if state.Pending == nil {
		state.Pending = map[string]discoverOperation{}
	}
	op, ok := state.Pending[sig]
	if ok && op.Terminal {
		return errDiscoverManualReview
	}
	if !ok {
		mediaID, e := s.discoverItemID(ctx, a, item)
		if e != nil {
			return e
		}
		baseline, e := s.historyFor(ctx, a, mediaID)
		if e != nil {
			return e
		}
		ids := []string{}
		for _, n := range baseline {
			if n.ID != "" {
				ids = append(ids, n.ID)
			}
		}
		op = discoverOperation{EventID: sig, MediaKey: mediaID, StartedAt: s.now().Unix(), ExpectedAt: want.Unix(), Baseline: ids}
		state.Pending[sig] = op
		if e = s.writeDiscoverJournal(ctx, key, state); e != nil {
			return e
		}
	}
	if !op.Triggered {
		if d := s.limiter(a.uuid).take(s.now()); d > 0 {
			return rateFaultError{retry: d}
		}
		q := url.Values{"identifier": {"tv.plex.provider.discover"}, "key": {op.MediaKey}}
		remoteAt, e := s.requestServerDate(ctx, http.MethodGet, s.discoverBase+"/actions/scrobble", a.token, q)
		if e != nil {
			return e
		}
		op.Triggered = true
		op.TriggeredAt = s.now().Unix()
		if !remoteAt.IsZero() {
			op.RemoteTriggeredAt = remoteAt.Unix()
		}
		state.Pending[sig] = op
		if e := s.writeDiscoverJournal(ctx, key, state); e != nil {
			return e
		}
	}
	if e := s.sleep(ctx, 2*time.Second); e != nil {
		return e
	}
	after, e := s.historyFor(ctx, a, op.MediaKey)
	if e != nil {
		return e
	}
	known := map[string]bool{}
	for _, id := range op.Baseline {
		known[id] = true
	}
	matches := []historyNode{}
	anchor := op.matchTime()
	for _, n := range after {
		if n.ID == "" || known[n.ID] {
			continue
		}
		at, parseErr := time.Parse(time.RFC3339Nano, n.Date)
		if parseErr == nil && abs64(at.Unix()-anchor) <= 120 {
			matches = append(matches, n)
		}
	}
	if op.ActivityID == "" {
		if len(matches) != 1 {
			if s.now().Sub(time.Unix(op.triggerTime(), 0)) >= discoverPendingTimeout {
				op.Terminal = true
				state.Pending[sig] = op
				if e := s.writeDiscoverJournal(ctx, key, state); e != nil {
					return e
				}
				s.logger.WarnContext(ctx, "Plex.tv watch history activity needs manual review",
					"component", "plex_discover", "operation", "identify_activity",
					"plex_account_id", a.plexAccountID, "plex_rating_key", item.RatingKey,
					"candidates", len(matches), "requested_watched_at", want.UTC().Format(time.RFC3339))
				return errDiscoverManualReview
			}
			return errors.New("missing or ambiguous Discover activity; pending write retained")
		}
		op.ActivityID = matches[0].ID
		state.Pending[sig] = op
		if e = s.writeDiscoverJournal(ctx, key, state); e != nil {
			return e
		}
	}
	body := map[string]any{"query": "mutation updateActivityDate($id: ID!, $input: UpdateActivityInput!) { updateActivity(id: $id, input: $input) { id } }", "variables": map[string]any{"id": op.ActivityID, "input": map[string]any{"date": want.UTC().Format(time.RFC3339)}}}
	var result activityResult
	if e = s.request(ctx, http.MethodPost, s.communityBase, a.token, nil, body, &result); e != nil {
		return e
	}
	if len(result.Errors) > 0 || result.Data.Update.ID != op.ActivityID {
		return errors.New("could not confirm dated activity in Discover")
	}
	state.Completed[sig] = s.now().Unix()
	delete(state.Pending, sig)
	return s.writeDiscoverJournal(ctx, key, state)
}

type rateFaultError struct{ retry time.Duration }

func (e rateFaultError) Error() string { return "Plex Discover rate limit reached" }
func discoverStateKey(a plexAccount) string {
	sum := sha256.Sum256([]byte(a.connectionScope + "\x00" + a.uuid + "\x00" + a.machineID))
	return "plex.discover." + hex.EncodeToString(sum[:20])
}
func (s *Server) readDiscoverJournal(ctx context.Context, key string) (discoverJournal, error) {
	h := s.host()
	if h == nil {
		return discoverJournal{}, errors.New("host state unavailable")
	}
	data, found, err := h.ReadInstanceState(ctx, key)
	if err != nil {
		return discoverJournal{}, err
	}
	if !found {
		return discoverJournal{Pending: map[string]discoverOperation{}, Completed: map[string]int64{}}, nil
	}
	var state discoverJournal
	err = json.Unmarshal(data, &state)
	return state, err
}
func (s *Server) writeDiscoverJournal(ctx context.Context, key string, state discoverJournal) error {
	if len(state.Pending) > 1000 || len(state.Completed) > 5000 {
		return errors.New("exceeded the Discover journal limit")
	}
	encoded, err := json.Marshal(state)
	if err != nil {
		return err
	}
	trimmed := 0
	if len(encoded) > discoverJournalLimit {
		// Completed markers only prove that an activity date was already
		// written. Pending operations must never be dropped, so evict the
		// oldest completed markers until the journal fits the host limit.
		completed := make([]string, 0, len(state.Completed))
		for sig := range state.Completed {
			completed = append(completed, sig)
		}
		sort.Slice(completed, func(i, j int) bool {
			left, right := state.Completed[completed[i]], state.Completed[completed[j]]
			if left != right {
				return left < right
			}
			return completed[i] < completed[j]
		})
		for len(encoded) > discoverJournalLimit && trimmed < len(completed) {
			excess := len(encoded) - discoverJournalLimit
			batch := excess/64 + 8
			if remaining := len(completed) - trimmed; batch > remaining {
				batch = remaining
			}
			for _, sig := range completed[trimmed : trimmed+batch] {
				delete(state.Completed, sig)
			}
			trimmed += batch
			encoded, err = json.Marshal(state)
			if err != nil {
				return err
			}
		}
		if len(encoded) > discoverJournalLimit {
			return fmt.Errorf("%w (%d bytes, %d pending)", errDiscoverJournalFull, len(encoded), len(state.Pending))
		}
		s.logger.WarnContext(ctx, "Discover journal trimmed to fit host storage", "component", "plex_discover", "operation", "write_journal", "journal_bytes", len(encoded), "limit_bytes", discoverJournalLimit, "trimmed_completed", trimmed, "pending", len(state.Pending))
	}
	return s.host().WriteInstanceState(ctx, key, encoded)
}

func (s *Server) discoverItemID(ctx context.Context, a plexAccount, item plexItem) (string, error) {
	kind := "movie"
	if item.Type == "episode" {
		kind = "episode"
	}
	if key := plexDiscoverRatingKey(item.GUID, kind); key != "" {
		return key, nil
	}
	ids, legacy := parseGUIDs(item.GUID, item.GUIDs)
	if ids.empty() && legacy != nil {
		ids.TVDB = legacy.ShowTVDB
	}
	var matches []string
	for _, guid := range ids.keys() {
		q := discoverMatchesQuery(item, kind, guid, legacy)
		var c plexContainer
		if err := s.request(ctx, http.MethodGet, s.metadataBase+"/library/metadata/matches", a.token, q, nil, &c); err != nil {
			return "", err
		}
		for _, candidate := range c.MediaContainer.Metadata {
			if candidate.Type != kind || candidate.RatingKey == "" {
				continue
			}
			ids2, _ := parseGUIDs(candidate.GUID, candidate.GUIDs)
			for _, x := range ids.keys() {
				for _, y := range ids2.keys() {
					if x == y {
						matches = append(matches, candidate.RatingKey)
					}
				}
			}
		}
	}
	uniq := map[string]bool{}
	for _, m := range matches {
		uniq[m] = true
	}
	if len(uniq) != 1 {
		return "", errors.New("could not resolve a unique media identity in Discover")
	}
	for m := range uniq {
		return m, nil
	}
	return "", errors.New("could not resolve the media identity in Discover")
}

// plexDiscoverRatingKey extracts the Discover ratingKey directly from a modern
// Plex agent GUID such as "plex://movie/<id>" or "plex://episode/<id>".
func plexDiscoverRatingKey(guid, kind string) string {
	raw := strings.TrimSpace(guid)
	prefix := "plex://" + kind + "/"
	if len(raw) <= len(prefix) || !strings.EqualFold(raw[:len(prefix)], prefix) {
		return ""
	}
	rest := raw[len(prefix):]
	if q := strings.IndexAny(rest, "?#"); q >= 0 {
		rest = rest[:q]
	}
	rest = strings.TrimSpace(rest)
	if rest == "" || strings.Contains(rest, "/") {
		return ""
	}
	return rest
}

// discoverMatchesQuery builds the metadata.provider.plex.tv match query for
// items without a native plex:// Discover GUID. Plex requires at least one of
// title, grandparentGuid, filename or plexHash on /library/metadata/matches
// (especially for type=4 episodes); candidate filtering still verifies exact
// external IDs.
func discoverMatchesQuery(item plexItem, kind, guid string, legacy *legacyEpisode) url.Values {
	q := url.Values{"type": {"1"}, "guid": {guid}, "includeGuids": {"1"}}
	if title := strings.TrimSpace(item.Title); title != "" {
		q.Set("title", title)
	}
	if kind == "episode" {
		q.Set("type", "4")
		if gpTitle := strings.TrimSpace(item.GrandparentTitle); gpTitle != "" {
			q.Set("grandparentTitle", gpTitle)
		}
		if gpGUID := discoverGrandparentGUID(item, legacy); gpGUID != "" {
			q.Set("grandparentGuid", gpGUID)
		}
		parentIndex := item.ParentIndex
		index := item.Index
		if legacy != nil {
			if parentIndex <= 0 && legacy.Season > 0 {
				parentIndex = legacy.Season
			}
			if index <= 0 && legacy.Episode > 0 {
				index = legacy.Episode
			}
		}
		if parentIndex > 0 {
			q.Set("parentIndex", strconv.Itoa(parentIndex))
		}
		if index > 0 {
			q.Set("index", strconv.Itoa(index))
		}
		return q
	}
	if item.Year > 0 {
		q.Set("year", strconv.Itoa(item.Year))
	}
	return q
}

func discoverGrandparentGUID(item plexItem, legacy *legacyEpisode) string {
	if key := plexDiscoverRatingKey(item.GrandparentGUID, "show"); key != "" {
		return "plex://show/" + key
	}
	gpIDs, _ := parseGUIDs(item.GrandparentGUID, item.GrandparentGUIDs)
	if keys := gpIDs.keys(); len(keys) > 0 {
		return keys[0]
	}
	if legacy != nil && legacy.ShowTVDB != "" {
		return "tvdb://" + legacy.ShowTVDB
	}
	return ""
}

func (s *Server) historyFor(ctx context.Context, a plexAccount, key string) ([]historyNode, error) {
	cursor := ""
	rows := []historyNode{}
	for i := 0; i < 100; i++ {
		var after any
		if cursor != "" {
			after = cursor
		}
		body := map[string]any{
			"query":     "query history($id: ID!, $after: String) { user(id: $id) { watchHistory(first: 100, after: $after) { nodes { id date metadataItem { id } } pageInfo { hasNextPage endCursor } } } }",
			"variables": map[string]any{"id": a.uuid, "after": after},
		}
		var result historyResult
		if e := s.request(ctx, http.MethodPost, s.communityBase, a.token, nil, body, &result); e != nil {
			return nil, e
		}
		if len(result.Errors) > 0 || result.Data.User.WatchHistory.Nodes == nil {
			return nil, errors.New("could not read Plex Discover history")
		}
		for _, n := range result.Data.User.WatchHistory.Nodes {
			if n.MetadataItem.ID == key {
				rows = append(rows, n)
			}
		}
		pi := result.Data.User.WatchHistory.PageInfo
		if !pi.HasNext {
			return rows, nil
		}
		if pi.EndCursor == "" || pi.EndCursor == cursor {
			return nil, errors.New("repeated cursor in Plex Discover history")
		}
		cursor = pi.EndCursor
	}
	return nil, errors.New("exceeded the Plex Discover history page limit")
}
