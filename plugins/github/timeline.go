package github

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ==============================
// 活动状态流与审阅裁决模型（design/0078 §1.4 & §10）
// ==============================

const (
	maxReviewInlineComments = 50
	timelineMergeWindow     = 5 * time.Minute
	timelineRESTPerPage     = 100
	maxTimelinePages        = 10
)

type ghTeam struct {
	Name         string `json:"name,omitempty"`
	Slug         string `json:"slug,omitempty"`
	CombinedSlug string `json:"combinedSlug,omitempty"`
}

type ghPullRequestReview struct {
	ID                int64  `json:"id"`
	NodeID            string `json:"node_id,omitempty"`
	User              ghUser `json:"user"`
	Body              string `json:"body"`
	BodyHTML          string `json:"body_html,omitempty"`
	State             string `json:"state"` // APPROVED | CHANGES_REQUESTED | COMMENTED | DISMISSED | PENDING
	HTMLURL           string `json:"html_url,omitempty"`
	CommitID          string `json:"commit_id,omitempty"`
	SubmittedAt       string `json:"submitted_at,omitempty"`
	AuthorAssociation string `json:"author_association,omitempty"`
}

type ghReviewRequest struct {
	Login       string
	AvatarURL   string
	IsTeam      bool
	AsCodeOwner bool
	Status      *ghUserStatus
}

type ghTimelineResult struct {
	Items         []rawTimelineItem
	IssueComments []ghIssueComment
	TotalCount    int
	RawShownCount int
	Truncated     bool
	HasMore       bool
	NextPage      int
}

// rawTimelineItem 保存完整 RFC3339 发生时刻供正序排序与 5 分钟归并窗口判断，
// 严禁在截断为展示日期后执行时间计算。
type rawTimelineItem struct {
	Entry            sliceTimelineEntry
	OccurredAt       time.Time
	HasTime          bool
	OrigIndex        int
	ReviewDatabaseID int64
	RawReviewState   string
	CommitItem       *sliceTimelineCommitRef
}

type sliceReviewInlineComment struct {
	ID           string `json:"id"`
	Path         string `json:"path"`
	Line         int    `json:"line"`
	StartLine    int    `json:"startLine,omitempty"`
	Side         string `json:"side"` // "additions" | "deletions"
	Author       string `json:"author,omitempty"`
	AuthorAvatar string `json:"authorAvatar,omitempty"`
	CreatedAt    string `json:"createdAt,omitempty"`
	Body         string `json:"body"`
	Resolved     bool   `json:"resolved,omitempty"`
	Outdated     bool   `json:"outdated,omitempty"`
	URL          string `json:"url,omitempty"`
}

type sliceTimelineCommitRef struct {
	SHA          string `json:"sha"`
	ShortSHA     string `json:"shortSha"`
	Message      string `json:"message"`
	Author       string `json:"author,omitempty"`
	AuthorAvatar string `json:"authorAvatar,omitempty"`
	CreatedAt    string `json:"createdAt,omitempty"`
	StatusTone   string `json:"statusTone,omitempty"` // "done" | "destructive" | "amber" | "muted"
	URL          string `json:"url,omitempty"`
}

type sliceTimelineLabelRef struct {
	Name  string `json:"name"`
	Color string `json:"color,omitempty"`
}

type sliceTimelineActorRef struct {
	Login     string `json:"login"`
	AvatarURL string `json:"avatarUrl,omitempty"`
	IsTeam    bool   `json:"isTeam,omitempty"`
}

type sliceTimelineSourceRef struct {
	Repo       string `json:"repo,omitempty"`
	Number     int    `json:"number,omitempty"`
	Title      string `json:"title,omitempty"`
	Kind       string `json:"kind,omitempty"`  // "pr" | "issue" | "commit"
	State      string `json:"state,omitempty"` // "open" | "closed" | "merged" | "draft"
	URL        string `json:"url,omitempty"`
	OpenViewID string `json:"openViewId,omitempty"`
}

type sliceTimelineEventDetail struct {
	From             string                  `json:"from,omitempty"`
	To               string                  `json:"to,omitempty"`
	Labels           []sliceTimelineLabelRef `json:"labels,omitempty"`
	Targets          []sliceTimelineActorRef `json:"targets,omitempty"`
	CommitSHA        string                  `json:"commitSha,omitempty"`
	CommitShortSHA   string                  `json:"commitShortSha,omitempty"`
	CommitURL        string                  `json:"commitUrl,omitempty"`
	CommitOpenViewID string                  `json:"commitOpenViewId,omitempty"`
	RefName          string                  `json:"refName,omitempty"`
	StateReason      string                  `json:"stateReason,omitempty"`
	LockReason       string                  `json:"lockReason,omitempty"`
	ReviewAuthor     string                  `json:"reviewAuthor,omitempty"`
	DismissalMessage string                  `json:"dismissalMessage,omitempty"`
	Source           *sliceTimelineSourceRef `json:"source,omitempty"`
}

type sliceTimelineEntry struct {
	ID               string                     `json:"id"`
	EntryKind        string                     `json:"entryKind"` // "comment" | "review" | "commit_group" | "event"
	EventType        string                     `json:"eventType,omitempty"`
	Author           string                     `json:"author,omitempty"`
	AuthorAvatar     string                     `json:"authorAvatar,omitempty"`
	Actor            string                     `json:"actor,omitempty"`
	ActorAvatar      string                     `json:"actorAvatar,omitempty"`
	Role             string                     `json:"role,omitempty"`
	CreatedAt        string                     `json:"createdAt,omitempty"`
	Body             string                     `json:"body,omitempty"`
	URL              string                     `json:"url,omitempty"`
	State            string                     `json:"state,omitempty"`
	StateLabel       string                     `json:"stateLabel,omitempty"`
	CommitShortSha   string                     `json:"commitShortSha,omitempty"`
	DismissedBy      string                     `json:"dismissedBy,omitempty"`
	DismissalMessage string                     `json:"dismissalMessage,omitempty"`
	InlineComments   []sliceReviewInlineComment `json:"inlineComments,omitempty"`
	Commits          []sliceTimelineCommitRef   `json:"commits,omitempty"`
	Summary          string                     `json:"summary,omitempty"`
	Detail           *sliceTimelineEventDetail  `json:"detail,omitempty"`
}

type sliceReviewerStatus struct {
	Login                string   `json:"login"`
	AvatarURL            string   `json:"avatarUrl,omitempty"`
	IsTeam               bool     `json:"isTeam,omitempty"`
	State                string   `json:"state"` // "approved" | "changes_requested" | "commented" | "dismissed" | "pending"
	SubmittedAt          string   `json:"submittedAt,omitempty"`
	LatestReviewAnchorID string   `json:"latestReviewAnchorId,omitempty"`
	IsCodeOwner          bool     `json:"isCodeOwner,omitempty"`
	CodeOwnerPaths       []string `json:"codeOwnerPaths,omitempty"`
	StatusBusy           bool     `json:"statusBusy,omitempty"`
	StatusEmoji          string   `json:"statusEmoji,omitempty"`
	StatusMessage        string   `json:"statusMessage,omitempty"`
}

type sliceReviewsSummary struct {
	Decision              string                `json:"decision,omitempty"`
	DecisionLabel         string                `json:"decisionLabel,omitempty"`
	ApprovedCount         int                   `json:"approvedCount"`
	ChangesRequestedCount int                   `json:"changesRequestedCount"`
	PendingCount          int                   `json:"pendingCount"`
	Reviewers             []sliceReviewerStatus `json:"reviewers"`
}

type sliceTimelineMeta struct {
	TotalCount int    `json:"totalCount"`
	ShownCount int    `json:"shownCount"`
	Truncated  bool   `json:"truncated,omitempty"`
	Degraded   bool   `json:"degraded,omitempty"`
	HasMore    bool   `json:"hasMore,omitempty"`
	NextCursor string `json:"nextCursor,omitempty"`
	NextPage   int    `json:"nextPage,omitempty"`
	Source     string `json:"source"` // "graphql" | "rest"
}

// ==============================
// GraphQL timelineItems 解析（28 项白名单 · design/0078 §10.2）
// ==============================

type gqlActorNode struct {
	Typename     string        `json:"__typename,omitempty"`
	Login        string        `json:"login,omitempty"`
	AvatarURL    string        `json:"avatarUrl,omitempty"`
	Name         string        `json:"name,omitempty"`
	Slug         string        `json:"slug,omitempty"`
	CombinedSlug string        `json:"combinedSlug,omitempty"`
	Status       *ghUserStatus `json:"status,omitempty"`
}

type gqlCommitBrief struct {
	OID            string `json:"oid,omitempty"`
	AbbreviatedOID string `json:"abbreviatedOid,omitempty"`
	MessageHead    string `json:"messageHeadline,omitempty"`
	CommittedDate  string `json:"committedDate,omitempty"`
	URL            string `json:"url,omitempty"`
	Repository     *struct {
		NameWithOwner string `json:"nameWithOwner,omitempty"`
	} `json:"repository,omitempty"`
	Author *struct {
		Name      string `json:"name,omitempty"`
		AvatarURL string `json:"avatarUrl,omitempty"`
		User      *struct {
			Login     string `json:"login,omitempty"`
			AvatarURL string `json:"avatarUrl,omitempty"`
		} `json:"user,omitempty"`
	} `json:"author,omitempty"`
	StatusCheckRollup *struct {
		State string `json:"state,omitempty"`
	} `json:"statusCheckRollup,omitempty"`
}

type gqlTimelineItemNode struct {
	Typename          string          `json:"__typename"`
	ID                string          `json:"id,omitempty"`
	DatabaseID        int64           `json:"databaseId,omitempty"`
	Body              string          `json:"body,omitempty"`
	BodyHTML          string          `json:"bodyHTML,omitempty"`
	State             string          `json:"state,omitempty"`
	StateReason       string          `json:"stateReason,omitempty"`
	LockReason        string          `json:"lockReason,omitempty"`
	AuthorAssociation string          `json:"authorAssociation,omitempty"`
	CreatedAt         string          `json:"createdAt,omitempty"`
	SubmittedAt       string          `json:"submittedAt,omitempty"`
	URL               string          `json:"url,omitempty"`
	Author            *gqlActorNode   `json:"author,omitempty"`
	Actor             *gqlActorNode   `json:"actor,omitempty"`
	Assignee          *gqlActorNode   `json:"assignee,omitempty"`
	RequestedReviewer *gqlActorNode   `json:"requestedReviewer,omitempty"`
	Label             *ghLabel        `json:"label,omitempty"`
	Commit            *gqlCommitBrief `json:"commit,omitempty"`
	BeforeCommit      *gqlCommitBrief `json:"beforeCommit,omitempty"`
	AfterCommit       *gqlCommitBrief `json:"afterCommit,omitempty"`
	CommitRepository  *struct {
		NameWithOwner string `json:"nameWithOwner,omitempty"`
	} `json:"commitRepository,omitempty"`
	PreviousTitle       string `json:"previousTitle,omitempty"`
	CurrentTitle        string `json:"currentTitle,omitempty"`
	PreviousRefName     string `json:"previousRefName,omitempty"`
	CurrentRefName      string `json:"currentRefName,omitempty"`
	HeadRefName         string `json:"headRefName,omitempty"`
	MergeRefName        string `json:"mergeRefName,omitempty"`
	MilestoneTitle      string `json:"milestoneTitle,omitempty"`
	DismissalMessage    string `json:"dismissalMessage,omitempty"`
	PreviousReviewState string `json:"previousReviewState,omitempty"`
	Review              *struct {
		DatabaseID int64         `json:"databaseId,omitempty"`
		Author     *gqlActorNode `json:"author,omitempty"`
	} `json:"review,omitempty"`
	Closer *struct {
		Typename       string `json:"__typename,omitempty"`
		OID            string `json:"oid,omitempty"`
		AbbreviatedOID string `json:"abbreviatedOid,omitempty"`
		Number         int    `json:"number,omitempty"`
		Title          string `json:"title,omitempty"`
		State          string `json:"state,omitempty"`
		Merged         bool   `json:"merged,omitempty"`
		IsDraft        bool   `json:"isDraft,omitempty"`
		URL            string `json:"url,omitempty"`
		Repository     *struct {
			NameWithOwner string `json:"nameWithOwner,omitempty"`
		} `json:"repository,omitempty"`
	} `json:"closer,omitempty"`
	Source *struct {
		Typename   string `json:"__typename,omitempty"`
		Number     int    `json:"number,omitempty"`
		Title      string `json:"title,omitempty"`
		State      string `json:"state,omitempty"`
		Merged     bool   `json:"merged,omitempty"`
		IsDraft    bool   `json:"isDraft,omitempty"`
		URL        string `json:"url,omitempty"`
		Repository *struct {
			NameWithOwner string `json:"nameWithOwner,omitempty"`
		} `json:"repository,omitempty"`
	} `json:"source,omitempty"`
}

func parseGraphQLTimelineItems(nodes []gqlTimelineItemNode, webHost, owner, repo, loc string) []rawTimelineItem {
	slug := owner + "/" + repo
	out := make([]rawTimelineItem, 0, len(nodes))
	for idx, n := range nodes {
		switch n.Typename {
		case "IssueComment":
			ts, ok := parseRFC3339Time(n.CreatedAt)
			var login, avatar string
			if n.Author != nil {
				login, avatar = strings.TrimSpace(n.Author.Login), strings.TrimSpace(n.Author.AvatarURL)
			}
			id := firstNonEmpty(n.ID, fmt.Sprintf("comment-%d", idx))
			if n.DatabaseID > 0 {
				id = strconv.FormatInt(n.DatabaseID, 10)
			}
			out = append(out, rawTimelineItem{
				OccurredAt: ts,
				HasTime:    ok,
				OrigIndex:  idx,
				Entry: sliceTimelineEntry{
					ID:           id,
					EntryKind:    "comment",
					Author:       login,
					AuthorAvatar: avatar,
					Role:         normalizeAuthorAssociation(n.AuthorAssociation),
					CreatedAt:    formatTimelineDisplayTime(n.CreatedAt, ts, ok),
					Body:         n.Body,
					URL:          safeWebHTTPURL(n.URL),
				},
			})

		case "PullRequestReview":
			rawState := strings.ToUpper(strings.TrimSpace(n.State))
			if rawState == "PENDING" {
				continue
			}
			rawTime := firstNonEmpty(n.SubmittedAt, n.CreatedAt)
			ts, ok := parseRFC3339Time(rawTime)
			var login, avatar string
			if n.Author != nil {
				login, avatar = strings.TrimSpace(n.Author.Login), strings.TrimSpace(n.Author.AvatarURL)
			}
			state := normalizeReviewStateLower(rawState)
			id := firstNonEmpty(n.ID, fmt.Sprintf("review-idx-%d", idx))
			if n.DatabaseID > 0 {
				id = fmt.Sprintf("review-%d", n.DatabaseID)
			}
			commitShort := ""
			if n.Commit != nil {
				commitShort = firstNonEmpty(strings.TrimSpace(n.Commit.AbbreviatedOID), shortCommitSHA(n.Commit.OID))
			}
			out = append(out, rawTimelineItem{
				OccurredAt:       ts,
				HasTime:          ok,
				OrigIndex:        idx,
				ReviewDatabaseID: n.DatabaseID,
				RawReviewState:   rawState,
				Entry: sliceTimelineEntry{
					ID:             id,
					EntryKind:      "review",
					Author:         login,
					AuthorAvatar:   avatar,
					Role:           normalizeAuthorAssociation(n.AuthorAssociation),
					CreatedAt:      formatTimelineDisplayTime(rawTime, ts, ok),
					State:          state,
					StateLabel:     formatReviewStateLabel(loc, state),
					CommitShortSha: commitShort,
					Body:           n.Body,
					URL:            safeWebHTTPURL(n.URL),
				},
			})

		case "PullRequestCommit":
			if n.Commit == nil || strings.TrimSpace(n.Commit.OID) == "" {
				continue
			}
			oid := strings.TrimSpace(n.Commit.OID)
			shortOID := firstNonEmpty(strings.TrimSpace(n.Commit.AbbreviatedOID), shortCommitSHA(oid))
			ts, ok := parseRFC3339Time(n.Commit.CommittedDate)
			displayTime := formatTimelineDisplayTime(n.Commit.CommittedDate, ts, ok)
			authorName := ""
			authorAvatar := ""
			if n.Commit.Author != nil {
				if n.Commit.Author.User != nil {
					authorName = strings.TrimSpace(n.Commit.Author.User.Login)
					authorAvatar = strings.TrimSpace(n.Commit.Author.User.AvatarURL)
				}
				if authorName == "" {
					authorName = strings.TrimSpace(n.Commit.Author.Name)
				}
				if authorAvatar == "" {
					authorAvatar = strings.TrimSpace(n.Commit.Author.AvatarURL)
				}
			}
			statusTone := ""
			if n.Commit.StatusCheckRollup != nil {
				statusTone = mapCommitRollupStateToTone(n.Commit.StatusCheckRollup.State)
			}
			commitURL := safeWebHTTPURL(n.URL)
			if commitURL == "" && slug != "/" {
				commitURL = fmt.Sprintf("https://%s/%s/commit/%s", normalizeGitHubHostname(webHost), slug, oid)
			}
			ref := &sliceTimelineCommitRef{
				SHA:          oid,
				ShortSHA:     shortOID,
				Message:      firstLine(n.Commit.MessageHead),
				Author:       authorName,
				AuthorAvatar: authorAvatar,
				CreatedAt:    displayTime,
				StatusTone:   statusTone,
				URL:          commitURL,
			}
			out = append(out, rawTimelineItem{
				OccurredAt: ts,
				HasTime:    ok,
				OrigIndex:  idx,
				CommitItem: ref,
				Entry: sliceTimelineEntry{
					ID:          firstNonEmpty(n.ID, fmt.Sprintf("committed-%s-%d", shortOID, idx)),
					Actor:       authorName,
					ActorAvatar: authorAvatar,
					CreatedAt:   displayTime,
				},
			})

		case "ReviewDismissedEvent":
			var reviewID int64
			reviewAuthor := ""
			if n.Review != nil {
				reviewID = n.Review.DatabaseID
				if n.Review.Author != nil {
					reviewAuthor = strings.TrimSpace(n.Review.Author.Login)
				}
			}
			detail := &sliceTimelineEventDetail{
				ReviewAuthor:     reviewAuthor,
				DismissalMessage: strings.TrimSpace(n.DismissalMessage),
			}
			if detail.ReviewAuthor == "" && detail.DismissalMessage == "" {
				detail = nil
			}
			item := buildGraphQLEventItem(idx, n.ID, "review_dismissed", n.CreatedAt, n.Actor, detail)
			item.ReviewDatabaseID = reviewID
			out = append(out, item)

		case "ReviewRequestedEvent", "ReviewRequestRemovedEvent":
			evType := "review_requested"
			if n.Typename == "ReviewRequestRemovedEvent" {
				evType = "review_request_removed"
			}
			var detail *sliceTimelineEventDetail
			if target, ok := gqlActorToRef(n.RequestedReviewer); ok {
				detail = &sliceTimelineEventDetail{Targets: []sliceTimelineActorRef{target}}
			}
			out = append(out, buildGraphQLEventItem(idx, n.ID, evType, n.CreatedAt, n.Actor, detail))

		case "HeadRefForcePushedEvent":
			detail := &sliceTimelineEventDetail{}
			if n.BeforeCommit != nil {
				detail.From = firstNonEmpty(strings.TrimSpace(n.BeforeCommit.AbbreviatedOID), shortCommitSHA(n.BeforeCommit.OID))
			}
			if n.AfterCommit != nil {
				detail.To = firstNonEmpty(strings.TrimSpace(n.AfterCommit.AbbreviatedOID), shortCommitSHA(n.AfterCommit.OID))
				sha, shortSHA, webURL, viewID := resolveSafeCommitLink(n.AfterCommit.OID, n.AfterCommit.URL, owner, repo, webHost)
				if sha != "" {
					detail.CommitSHA = sha
					detail.CommitShortSHA = firstNonEmpty(detail.To, shortSHA)
					detail.CommitURL = webURL
					detail.CommitOpenViewID = viewID
				}
			}
			if detail.From == "" && detail.To == "" && detail.CommitSHA == "" {
				detail = nil
			}
			out = append(out, buildGraphQLEventItem(idx, n.ID, "force_pushed", n.CreatedAt, n.Actor, detail))

		case "BaseRefChangedEvent":
			var detail *sliceTimelineEventDetail
			from := strings.TrimSpace(n.PreviousRefName)
			to := strings.TrimSpace(n.CurrentRefName)
			if from != "" || to != "" {
				detail = &sliceTimelineEventDetail{From: from, To: to}
			}
			out = append(out, buildGraphQLEventItem(idx, n.ID, "base_ref_changed", n.CreatedAt, n.Actor, detail))

		case "HeadRefDeletedEvent":
			var detail *sliceTimelineEventDetail
			if ref := strings.TrimSpace(n.HeadRefName); ref != "" {
				detail = &sliceTimelineEventDetail{RefName: ref}
			}
			out = append(out, buildGraphQLEventItem(idx, n.ID, "branch_deleted", n.CreatedAt, n.Actor, detail))

		case "HeadRefRestoredEvent":
			out = append(out, buildGraphQLEventItem(idx, n.ID, "branch_restored", n.CreatedAt, n.Actor, nil))

		case "RenamedTitleEvent":
			detail := &sliceTimelineEventDetail{
				From: strings.TrimSpace(n.PreviousTitle),
				To:   strings.TrimSpace(n.CurrentTitle),
			}
			out = append(out, buildGraphQLEventItem(idx, n.ID, "renamed", n.CreatedAt, n.Actor, detail))

		case "ClosedEvent":
			detail := &sliceTimelineEventDetail{
				StateReason: strings.ToLower(strings.TrimSpace(n.StateReason)),
			}
			if n.Closer != nil {
				switch n.Closer.Typename {
				case "Commit":
					cOwner, cRepo := owner, repo
					if n.Closer.Repository != nil {
						if o, r, ok := splitRepoSlug(n.Closer.Repository.NameWithOwner); ok {
							cOwner, cRepo = o, r
						}
					}
					sha, shortSHA, webURL, viewID := resolveSafeCommitLink(n.Closer.OID, n.Closer.URL, cOwner, cRepo, webHost)
					if sha != "" {
						detail.CommitSHA = sha
						detail.CommitShortSHA = firstNonEmpty(strings.TrimSpace(n.Closer.AbbreviatedOID), shortSHA)
						detail.CommitURL = webURL
						detail.CommitOpenViewID = viewID
					}
				case "PullRequest":
					srcRepo := slug
					if n.Closer.Repository != nil && strings.TrimSpace(n.Closer.Repository.NameWithOwner) != "" {
						srcRepo = strings.TrimSpace(n.Closer.Repository.NameWithOwner)
					}
					if n.Closer.Number > 0 {
						detail.Source = &sliceTimelineSourceRef{
							Repo:       srcRepo,
							Number:     n.Closer.Number,
							Title:      strings.TrimSpace(n.Closer.Title),
							Kind:       "pr",
							State:      normalizeGraphQLSourceState("PullRequest", n.Closer.State, n.Closer.Merged, n.Closer.IsDraft),
							URL:        safeWebHTTPURL(n.Closer.URL),
							OpenViewID: formatPRViewID(srcRepo, n.Closer.Number),
						}
					}
				}
			}
			if detail.StateReason == "" && detail.CommitSHA == "" && detail.Source == nil {
				detail = nil
			}
			out = append(out, buildGraphQLEventItem(idx, n.ID, "closed", n.CreatedAt, n.Actor, detail))

		case "ReopenedEvent":
			out = append(out, buildGraphQLEventItem(idx, n.ID, "reopened", n.CreatedAt, n.Actor, nil))

		case "MergedEvent":
			detail := &sliceTimelineEventDetail{
				RefName: strings.TrimSpace(n.MergeRefName),
			}
			if n.Commit != nil {
				sha, shortSHA, webURL, viewID := resolveSafeCommitLink(n.Commit.OID, n.Commit.URL, owner, repo, webHost)
				if sha != "" {
					detail.CommitSHA = sha
					detail.CommitShortSHA = firstNonEmpty(strings.TrimSpace(n.Commit.AbbreviatedOID), shortSHA)
					detail.CommitURL = webURL
					detail.CommitOpenViewID = viewID
				}
			}
			if detail.RefName == "" && detail.CommitSHA == "" {
				detail = nil
			}
			out = append(out, buildGraphQLEventItem(idx, n.ID, "merged", n.CreatedAt, n.Actor, detail))

		case "ConvertToDraftEvent":
			out = append(out, buildGraphQLEventItem(idx, n.ID, "draft", n.CreatedAt, n.Actor, nil))

		case "ReadyForReviewEvent":
			out = append(out, buildGraphQLEventItem(idx, n.ID, "ready_for_review", n.CreatedAt, n.Actor, nil))

		case "LabeledEvent", "UnlabeledEvent":
			evType := "labeled"
			if n.Typename == "UnlabeledEvent" {
				evType = "unlabeled"
			}
			var detail *sliceTimelineEventDetail
			if n.Label != nil && strings.TrimSpace(n.Label.Name) != "" {
				detail = &sliceTimelineEventDetail{
					Labels: []sliceTimelineLabelRef{{
						Name:  strings.TrimSpace(n.Label.Name),
						Color: normalizeHexColor6(n.Label.Color),
					}},
				}
			}
			out = append(out, buildGraphQLEventItem(idx, n.ID, evType, n.CreatedAt, n.Actor, detail))

		case "AssignedEvent", "UnassignedEvent":
			evType := "assigned"
			if n.Typename == "UnassignedEvent" {
				evType = "unassigned"
			}
			var detail *sliceTimelineEventDetail
			if target, ok := gqlActorToRef(n.Assignee); ok {
				detail = &sliceTimelineEventDetail{Targets: []sliceTimelineActorRef{target}}
			}
			out = append(out, buildGraphQLEventItem(idx, n.ID, evType, n.CreatedAt, n.Actor, detail))

		case "MilestonedEvent", "DemilestonedEvent":
			evType := "milestoned"
			if n.Typename == "DemilestonedEvent" {
				evType = "demilestoned"
			}
			var detail *sliceTimelineEventDetail
			if ms := strings.TrimSpace(n.MilestoneTitle); ms != "" {
				detail = &sliceTimelineEventDetail{RefName: ms}
				if evType == "milestoned" {
					detail.To = ms
				} else {
					detail.From = ms
				}
			}
			out = append(out, buildGraphQLEventItem(idx, n.ID, evType, n.CreatedAt, n.Actor, detail))

		case "CrossReferencedEvent":
			if n.Source == nil || n.Source.Number <= 0 {
				continue
			}
			srcRepo := slug
			if n.Source.Repository != nil && strings.TrimSpace(n.Source.Repository.NameWithOwner) != "" {
				srcRepo = strings.TrimSpace(n.Source.Repository.NameWithOwner)
			}
			kind := "issue"
			openViewID := formatIssueViewID(srcRepo, n.Source.Number)
			if n.Source.Typename == "PullRequest" {
				kind = "pr"
				openViewID = formatPRViewID(srcRepo, n.Source.Number)
			}
			detail := &sliceTimelineEventDetail{
				Source: &sliceTimelineSourceRef{
					Repo:       srcRepo,
					Number:     n.Source.Number,
					Title:      strings.TrimSpace(n.Source.Title),
					Kind:       kind,
					State:      normalizeGraphQLSourceState(n.Source.Typename, n.Source.State, n.Source.Merged, n.Source.IsDraft),
					URL:        safeWebHTTPURL(n.Source.URL),
					OpenViewID: openViewID,
				},
			}
			out = append(out, buildGraphQLEventItem(idx, n.ID, "cross_referenced", n.CreatedAt, n.Actor, detail))

		case "ReferencedEvent":
			// 跨无权限私有仓引用时 commit 或 commitRepository 可能为 null，判空跳过避免空引用行。
			if n.Commit == nil || strings.TrimSpace(n.Commit.OID) == "" {
				continue
			}
			cOwner, cRepo := owner, repo
			if n.CommitRepository != nil {
				if o, r, ok := splitRepoSlug(n.CommitRepository.NameWithOwner); ok {
					cOwner, cRepo = o, r
				}
			}
			sha, shortSHA, webURL, viewID := resolveSafeCommitLink(n.Commit.OID, n.Commit.URL, cOwner, cRepo, webHost)
			if sha == "" {
				continue
			}
			detail := &sliceTimelineEventDetail{
				CommitSHA:        sha,
				CommitShortSHA:   firstNonEmpty(strings.TrimSpace(n.Commit.AbbreviatedOID), shortSHA),
				CommitURL:        webURL,
				CommitOpenViewID: viewID,
			}
			item := buildGraphQLEventItem(idx, n.ID, "referenced", n.CreatedAt, n.Actor, detail)
			item.Entry.Summary = firstLine(n.Commit.MessageHead)
			out = append(out, item)

		case "LockedEvent":
			var detail *sliceTimelineEventDetail
			if lr := strings.ToLower(strings.TrimSpace(n.LockReason)); lr != "" {
				detail = &sliceTimelineEventDetail{LockReason: lr}
			}
			out = append(out, buildGraphQLEventItem(idx, n.ID, "locked", n.CreatedAt, n.Actor, detail))

		case "UnlockedEvent":
			out = append(out, buildGraphQLEventItem(idx, n.ID, "unlocked", n.CreatedAt, n.Actor, nil))

		case "PinnedEvent":
			out = append(out, buildGraphQLEventItem(idx, n.ID, "pinned", n.CreatedAt, n.Actor, nil))

		case "UnpinnedEvent":
			out = append(out, buildGraphQLEventItem(idx, n.ID, "unpinned", n.CreatedAt, n.Actor, nil))
		}
	}
	return out
}

func buildGraphQLEventItem(idx int, nodeID, eventType, createdAt string, actor *gqlActorNode, detail *sliceTimelineEventDetail) rawTimelineItem {
	ts, ok := parseRFC3339Time(createdAt)
	var login, avatar string
	if actor != nil {
		login = strings.TrimSpace(actor.Login)
		avatar = strings.TrimSpace(actor.AvatarURL)
	}
	return rawTimelineItem{
		OccurredAt: ts,
		HasTime:    ok,
		OrigIndex:  idx,
		Entry: sliceTimelineEntry{
			ID:          firstNonEmpty(strings.TrimSpace(nodeID), fmt.Sprintf("gql-%s-%d", eventType, idx)),
			EntryKind:   "event",
			EventType:   eventType,
			Actor:       login,
			ActorAvatar: avatar,
			CreatedAt:   formatTimelineDisplayTime(createdAt, ts, ok),
			Detail:      detail,
		},
	}
}

func gqlActorToRef(a *gqlActorNode) (sliceTimelineActorRef, bool) {
	if a == nil {
		return sliceTimelineActorRef{}, false
	}
	if a.Typename == "Team" || (a.Login == "" && (a.CombinedSlug != "" || a.Slug != "" || a.Name != "")) {
		name := firstNonEmpty(strings.TrimSpace(a.CombinedSlug), strings.TrimSpace(a.Slug), strings.TrimSpace(a.Name))
		if name == "" {
			return sliceTimelineActorRef{}, false
		}
		return sliceTimelineActorRef{Login: name, IsTeam: true}, true
	}
	login := strings.TrimSpace(a.Login)
	if login == "" {
		return sliceTimelineActorRef{}, false
	}
	return sliceTimelineActorRef{
		Login:     login,
		AvatarURL: strings.TrimSpace(a.AvatarURL),
	}, true
}

func gqlActorToReviewRequest(a *gqlActorNode) (ghReviewRequest, bool) {
	ref, ok := gqlActorToRef(a)
	if !ok {
		return ghReviewRequest{}, false
	}
	return ghReviewRequest{
		Login:     ref.Login,
		AvatarURL: ref.AvatarURL,
		IsTeam:    ref.IsTeam,
		Status:    a.Status,
	}, true
}

// ==============================
// REST /issues/{n}/timeline 异构 JSON 解析与 Link 尾页解析（design/0078 §10.2）
// ==============================

type restTimelineRawEvent struct {
	ID                int64           `json:"id"`
	NodeID            string          `json:"node_id"`
	Event             string          `json:"event"`
	CreatedAt         string          `json:"created_at"`
	SubmittedAt       string          `json:"submitted_at"`
	UpdatedAt         string          `json:"updated_at"`
	Body              string          `json:"body"`
	BodyHTML          string          `json:"body_html,omitempty"`
	State             string          `json:"state"`
	StateReason       string          `json:"state_reason"`
	LockReason        string          `json:"lock_reason"`
	HTMLURL           string          `json:"html_url"`
	URL               string          `json:"url"`
	CommitID          string          `json:"commit_id"`
	CommitURL         string          `json:"commit_url"`
	SHA               string          `json:"sha"`
	Message           string          `json:"message"`
	AuthorAssociation string          `json:"author_association"`
	Actor             *ghUser         `json:"actor"`
	User              *ghUser         `json:"user"`
	Author            json.RawMessage `json:"author"`
	Committer         json.RawMessage `json:"committer"`
	Label             *ghLabel        `json:"label"`
	Assignee          *ghUser         `json:"assignee"`
	Assigner          *ghUser         `json:"assigner"`
	Milestone         *ghMilestone    `json:"milestone"`
	Rename            *struct {
		From string `json:"from"`
		To   string `json:"to"`
	} `json:"rename"`
	RequestedReviewer *ghUser `json:"requested_reviewer"`
	RequestedTeam     *ghTeam `json:"requested_team"`
	DismissedReview   *struct {
		ReviewID         int64  `json:"review_id"`
		State            string `json:"state"`
		DismissalMessage string `json:"dismissal_message"`
	} `json:"dismissed_review"`
	Source *struct {
		Type  string `json:"type"`
		Issue *struct {
			Number      int    `json:"number"`
			Title       string `json:"title"`
			State       string `json:"state"`
			Draft       bool   `json:"draft"`
			HTMLURL     string `json:"html_url"`
			PullRequest *struct {
				HTMLURL  string  `json:"html_url"`
				MergedAt *string `json:"merged_at"`
			} `json:"pull_request"`
			Repository *struct {
				FullName string `json:"full_name"`
			} `json:"repository"`
		} `json:"issue"`
	} `json:"source"`
}

func parseLinkHeaderLastPage(linkHeader string) int {
	if strings.TrimSpace(linkHeader) == "" {
		return 1
	}
	for _, part := range strings.Split(linkHeader, ",") {
		seg := strings.TrimSpace(part)
		if !strings.Contains(seg, `rel="last"`) && !strings.Contains(seg, "rel=last") {
			continue
		}
		start := strings.IndexByte(seg, '<')
		end := strings.IndexByte(seg, '>')
		if start < 0 || end <= start+1 {
			continue
		}
		u, err := url.Parse(strings.TrimSpace(seg[start+1 : end]))
		if err != nil {
			continue
		}
		if page, err := strconv.Atoi(strings.TrimSpace(u.Query().Get("page"))); err == nil && page > 1 {
			return page
		}
	}
	return 1
}

func parseRESTTimelineEvents(rawEvents []json.RawMessage, webHost, owner, repo, loc string) ([]rawTimelineItem, []ghIssueComment) {
	slug := owner + "/" + repo
	items := make([]rawTimelineItem, 0, len(rawEvents))
	comments := make([]ghIssueComment, 0)

	for idx, raw := range rawEvents {
		var ev restTimelineRawEvent
		if err := json.Unmarshal(raw, &ev); err != nil {
			continue
		}
		evName := strings.ToLower(strings.TrimSpace(ev.Event))
		if evName == "" {
			continue
		}
		switch evName {
		case "subscribed", "unsubscribed", "mentioned", "line-commented", "commit-commented", "comment_deleted":
			continue

		case "commented":
			user := firstUser(ev.User, ev.Actor)
			ts, ok := parseRFC3339Time(ev.CreatedAt)
			id := firstNonEmpty(strings.TrimSpace(ev.NodeID), fmt.Sprintf("comment-%d", idx))
			if ev.ID > 0 {
				id = strconv.FormatInt(ev.ID, 10)
			}
			comments = append(comments, ghIssueComment{
				ID:                ev.ID,
				Body:              ev.Body,
				BodyHTML:          ev.BodyHTML,
				HTMLURL:           safeWebHTTPURL(ev.HTMLURL),
				AuthorAssociation: ev.AuthorAssociation,
				CreatedAt:         ev.CreatedAt,
				UpdatedAt:         ev.UpdatedAt,
				User:              user,
			})
			items = append(items, rawTimelineItem{
				OccurredAt: ts,
				HasTime:    ok,
				OrigIndex:  idx,
				Entry: sliceTimelineEntry{
					ID:           id,
					EntryKind:    "comment",
					Author:       user.Login,
					AuthorAvatar: user.AvatarURL,
					Role:         normalizeAuthorAssociation(ev.AuthorAssociation),
					CreatedAt:    formatTimelineDisplayTime(ev.CreatedAt, ts, ok),
					Body:         ev.Body,
					URL:          safeWebHTTPURL(ev.HTMLURL),
				},
			})

		case "reviewed":
			rawState := strings.ToUpper(strings.TrimSpace(ev.State))
			if rawState == "PENDING" {
				continue
			}
			user := firstUser(ev.User, ev.Actor)
			rawTime := firstNonEmpty(ev.SubmittedAt, ev.CreatedAt)
			ts, ok := parseRFC3339Time(rawTime)
			state := normalizeReviewStateLower(rawState)
			id := firstNonEmpty(strings.TrimSpace(ev.NodeID), fmt.Sprintf("review-idx-%d", idx))
			if ev.ID > 0 {
				id = fmt.Sprintf("review-%d", ev.ID)
			}
			items = append(items, rawTimelineItem{
				OccurredAt:       ts,
				HasTime:          ok,
				OrigIndex:        idx,
				ReviewDatabaseID: ev.ID,
				RawReviewState:   rawState,
				Entry: sliceTimelineEntry{
					ID:             id,
					EntryKind:      "review",
					Author:         user.Login,
					AuthorAvatar:   user.AvatarURL,
					Role:           normalizeAuthorAssociation(ev.AuthorAssociation),
					CreatedAt:      formatTimelineDisplayTime(rawTime, ts, ok),
					State:          state,
					StateLabel:     formatReviewStateLabel(loc, state),
					CommitShortSha: shortCommitSHA(ev.CommitID),
					Body:           ev.Body,
					URL:            safeWebHTTPURL(ev.HTMLURL),
				},
			})

		case "committed":
			sha := firstNonEmpty(strings.TrimSpace(ev.SHA), strings.TrimSpace(ev.CommitID))
			if sha == "" {
				continue
			}
			gitAuthorName, gitAuthorDate := parseRESTGitActor(ev.Author)
			gitCommName, gitCommDate := parseRESTGitActor(ev.Committer)
			rawTime := firstNonEmpty(gitAuthorDate, gitCommDate, ev.CreatedAt)
			ts, ok := parseRFC3339Time(rawTime)
			displayTime := formatTimelineDisplayTime(rawTime, ts, ok)
			authorName := firstNonEmpty(gitAuthorName, gitCommName)
			authorAvatar := ""
			if ev.Actor != nil {
				if authorName == "" {
					authorName = strings.TrimSpace(ev.Actor.Login)
				}
				authorAvatar = strings.TrimSpace(ev.Actor.AvatarURL)
			}
			shortSHA := shortCommitSHA(sha)
			commitURL := safeWebHTTPURL(ev.HTMLURL)
			if commitURL == "" {
				_, _, webURL, _ := resolveSafeCommitLink(sha, ev.CommitURL, owner, repo, webHost)
				commitURL = webURL
			}
			ref := &sliceTimelineCommitRef{
				SHA:          sha,
				ShortSHA:     shortSHA,
				Message:      firstLine(ev.Message),
				Author:       authorName,
				AuthorAvatar: authorAvatar,
				CreatedAt:    displayTime,
				URL:          commitURL,
			}
			items = append(items, rawTimelineItem{
				OccurredAt: ts,
				HasTime:    ok,
				OrigIndex:  idx,
				CommitItem: ref,
				Entry: sliceTimelineEntry{
					ID:          firstNonEmpty(strings.TrimSpace(ev.NodeID), fmt.Sprintf("committed-%s-%d", shortSHA, idx)),
					Actor:       authorName,
					ActorAvatar: authorAvatar,
					CreatedAt:   displayTime,
				},
			})

		case "renamed":
			var detail *sliceTimelineEventDetail
			if ev.Rename != nil {
				detail = &sliceTimelineEventDetail{
					From: strings.TrimSpace(ev.Rename.From),
					To:   strings.TrimSpace(ev.Rename.To),
				}
			}
			items = append(items, buildRESTEventItem(idx, ev, "renamed", "", detail))

		case "closed":
			detail := &sliceTimelineEventDetail{
				StateReason: strings.ToLower(strings.TrimSpace(ev.StateReason)),
			}
			if sha, shortSHA, webURL, viewID := resolveSafeCommitLink(ev.CommitID, ev.CommitURL, owner, repo, webHost); sha != "" {
				detail.CommitSHA = sha
				detail.CommitShortSHA = shortSHA
				detail.CommitURL = webURL
				detail.CommitOpenViewID = viewID
			}
			if detail.StateReason == "" && detail.CommitSHA == "" {
				detail = nil
			}
			items = append(items, buildRESTEventItem(idx, ev, "closed", "", detail))

		case "reopened":
			items = append(items, buildRESTEventItem(idx, ev, "reopened", "", nil))

		case "merged":
			var detail *sliceTimelineEventDetail
			if sha, shortSHA, webURL, viewID := resolveSafeCommitLink(ev.CommitID, ev.CommitURL, owner, repo, webHost); sha != "" {
				detail = &sliceTimelineEventDetail{
					CommitSHA:        sha,
					CommitShortSHA:   shortSHA,
					CommitURL:        webURL,
					CommitOpenViewID: viewID,
				}
			}
			items = append(items, buildRESTEventItem(idx, ev, "merged", "", detail))

		case "convert_to_draft":
			items = append(items, buildRESTEventItem(idx, ev, "draft", "", nil))

		case "ready_for_review":
			items = append(items, buildRESTEventItem(idx, ev, "ready_for_review", "", nil))

		case "labeled", "unlabeled":
			var detail *sliceTimelineEventDetail
			if ev.Label != nil && strings.TrimSpace(ev.Label.Name) != "" {
				detail = &sliceTimelineEventDetail{
					Labels: []sliceTimelineLabelRef{{
						Name:  strings.TrimSpace(ev.Label.Name),
						Color: normalizeHexColor6(ev.Label.Color),
					}},
				}
			}
			items = append(items, buildRESTEventItem(idx, ev, evName, "", detail))

		case "assigned", "unassigned":
			var detail *sliceTimelineEventDetail
			if ev.Assignee != nil && strings.TrimSpace(ev.Assignee.Login) != "" {
				detail = &sliceTimelineEventDetail{
					Targets: []sliceTimelineActorRef{{
						Login:     strings.TrimSpace(ev.Assignee.Login),
						AvatarURL: strings.TrimSpace(ev.Assignee.AvatarURL),
					}},
				}
			}
			if ev.Actor == nil && ev.Assigner != nil {
				ev.Actor = ev.Assigner
			}
			items = append(items, buildRESTEventItem(idx, ev, evName, "", detail))

		case "review_requested", "review_request_removed":
			var detail *sliceTimelineEventDetail
			if ev.RequestedReviewer != nil && strings.TrimSpace(ev.RequestedReviewer.Login) != "" {
				detail = &sliceTimelineEventDetail{
					Targets: []sliceTimelineActorRef{{
						Login:     strings.TrimSpace(ev.RequestedReviewer.Login),
						AvatarURL: strings.TrimSpace(ev.RequestedReviewer.AvatarURL),
					}},
				}
			} else if ev.RequestedTeam != nil {
				teamName := normalizeRESTTeamDisplaySlug(owner, *ev.RequestedTeam)
				if teamName != "" {
					detail = &sliceTimelineEventDetail{
						Targets: []sliceTimelineActorRef{{Login: teamName, IsTeam: true}},
					}
				}
			}
			items = append(items, buildRESTEventItem(idx, ev, evName, "", detail))

		case "review_dismissed":
			var (
				reviewID int64
				detail   *sliceTimelineEventDetail
			)
			if ev.DismissedReview != nil {
				reviewID = ev.DismissedReview.ReviewID
				if msg := strings.TrimSpace(ev.DismissedReview.DismissalMessage); msg != "" {
					detail = &sliceTimelineEventDetail{DismissalMessage: msg}
				}
			}
			item := buildRESTEventItem(idx, ev, "review_dismissed", strconv.FormatInt(reviewID, 10), detail)
			item.ReviewDatabaseID = reviewID
			items = append(items, item)

		case "milestoned", "demilestoned":
			var detail *sliceTimelineEventDetail
			if ev.Milestone != nil && strings.TrimSpace(ev.Milestone.Title) != "" {
				ms := strings.TrimSpace(ev.Milestone.Title)
				detail = &sliceTimelineEventDetail{RefName: ms}
				if evName == "milestoned" {
					detail.To = ms
				} else {
					detail.From = ms
				}
			}
			items = append(items, buildRESTEventItem(idx, ev, evName, "", detail))

		case "base_ref_changed":
			items = append(items, buildRESTEventItem(idx, ev, "base_ref_changed", "", nil))

		case "head_ref_force_pushed":
			var detail *sliceTimelineEventDetail
			if sha, shortSHA, webURL, viewID := resolveSafeCommitLink(ev.CommitID, ev.CommitURL, owner, repo, webHost); sha != "" {
				detail = &sliceTimelineEventDetail{
					To:               shortSHA,
					CommitSHA:        sha,
					CommitShortSHA:   shortSHA,
					CommitURL:        webURL,
					CommitOpenViewID: viewID,
				}
			}
			items = append(items, buildRESTEventItem(idx, ev, "force_pushed", "", detail))

		case "head_ref_deleted":
			items = append(items, buildRESTEventItem(idx, ev, "branch_deleted", "", nil))

		case "head_ref_restored":
			items = append(items, buildRESTEventItem(idx, ev, "branch_restored", "", nil))

		case "referenced":
			sha, shortSHA, webURL, viewID := resolveSafeCommitLink(ev.CommitID, ev.CommitURL, owner, repo, webHost)
			if sha == "" {
				continue
			}
			detail := &sliceTimelineEventDetail{
				CommitSHA:        sha,
				CommitShortSHA:   shortSHA,
				CommitURL:        webURL,
				CommitOpenViewID: viewID,
			}
			items = append(items, buildRESTEventItem(idx, ev, "referenced", shortSHA, detail))

		case "cross-referenced":
			if ev.Source == nil || ev.Source.Issue == nil {
				continue
			}
			src := ev.Source.Issue
			rawHTML := strings.TrimSpace(src.HTMLURL)
			if rawHTML == "" && src.PullRequest != nil {
				rawHTML = strings.TrimSpace(src.PullRequest.HTMLURL)
			}
			parsed, parsedOK := parseGitHubEntityURL(rawHTML, webHost)
			srcRepo := slug
			if parsedOK {
				srcRepo = parsed.Owner + "/" + parsed.Repo
			} else if src.Repository != nil && strings.TrimSpace(src.Repository.FullName) != "" {
				srcRepo = strings.TrimSpace(src.Repository.FullName)
			}
			num := src.Number
			if num <= 0 && parsedOK {
				num = parsed.Number
			}
			if num <= 0 {
				continue
			}
			kind := "issue"
			if src.PullRequest != nil || (parsedOK && parsed.Kind == "pr") {
				kind = "pr"
			}
			state := strings.ToLower(strings.TrimSpace(src.State))
			if kind == "pr" {
				if src.PullRequest != nil && src.PullRequest.MergedAt != nil && strings.TrimSpace(*src.PullRequest.MergedAt) != "" {
					state = "merged"
				} else if src.Draft && state == "open" {
					state = "draft"
				}
			}
			openViewID := formatIssueViewID(srcRepo, num)
			webURL := safeWebHTTPURL(rawHTML)
			if kind == "pr" {
				openViewID = formatPRViewID(srcRepo, num)
				if parsedOK && parsed.Kind == "pr" && parsed.CanonicalURL != "" {
					webURL = parsed.CanonicalURL
				}
			} else if parsedOK && parsed.CanonicalURL != "" {
				webURL = parsed.CanonicalURL
			}
			detail := &sliceTimelineEventDetail{
				Source: &sliceTimelineSourceRef{
					Repo:       srcRepo,
					Number:     num,
					Title:      strings.TrimSpace(src.Title),
					Kind:       kind,
					State:      state,
					URL:        webURL,
					OpenViewID: openViewID,
				},
			}
			items = append(items, buildRESTEventItem(idx, ev, "cross_referenced", fmt.Sprintf("%s-%d", srcRepo, num), detail))

		case "locked":
			var detail *sliceTimelineEventDetail
			if lr := strings.ToLower(strings.TrimSpace(ev.LockReason)); lr != "" {
				detail = &sliceTimelineEventDetail{LockReason: lr}
			}
			items = append(items, buildRESTEventItem(idx, ev, "locked", "", detail))

		case "unlocked", "pinned", "unpinned":
			items = append(items, buildRESTEventItem(idx, ev, evName, "", nil))

		default:
			user := firstUser(ev.Actor, ev.User)
			if user.Login == "" {
				continue
			}
			item := buildRESTEventItem(idx, ev, "generic", evName, nil)
			item.Entry.Summary = evName
			items = append(items, item)
		}
	}
	return items, comments
}

func buildRESTEventItem(idx int, ev restTimelineRawEvent, eventType, disambiguator string, detail *sliceTimelineEventDetail) rawTimelineItem {
	user := firstUser(ev.Actor, ev.User)
	ts, ok := parseRFC3339Time(ev.CreatedAt)
	var id string
	if ev.ID > 0 {
		id = fmt.Sprintf("ev-%d", ev.ID)
	} else if nodeID := strings.TrimSpace(ev.NodeID); nodeID != "" {
		id = nodeID
	} else if disambiguator != "" {
		id = fmt.Sprintf("%s-%s-%d", eventType, disambiguator, idx)
	} else {
		id = fmt.Sprintf("%s-%d", eventType, idx)
	}
	return rawTimelineItem{
		OccurredAt: ts,
		HasTime:    ok,
		OrigIndex:  idx,
		Entry: sliceTimelineEntry{
			ID:          id,
			EntryKind:   "event",
			EventType:   eventType,
			Actor:       user.Login,
			ActorAvatar: user.AvatarURL,
			CreatedAt:   formatTimelineDisplayTime(ev.CreatedAt, ts, ok),
			Detail:      detail,
		},
	}
}

func parseRESTGitActor(raw json.RawMessage) (name, date string) {
	if len(raw) == 0 {
		return "", ""
	}
	var gitActor struct {
		Name  string `json:"name"`
		Login string `json:"login"`
		Date  string `json:"date"`
	}
	if err := json.Unmarshal(raw, &gitActor); err != nil {
		return "", ""
	}
	return firstNonEmpty(strings.TrimSpace(gitActor.Login), strings.TrimSpace(gitActor.Name)), strings.TrimSpace(gitActor.Date)
}

func firstUser(candidates ...*ghUser) ghUser {
	for _, u := range candidates {
		if u != nil && (strings.TrimSpace(u.Login) != "" || strings.TrimSpace(u.AvatarURL) != "") {
			return ghUser{
				Login:     strings.TrimSpace(u.Login),
				AvatarURL: strings.TrimSpace(u.AvatarURL),
			}
		}
	}
	return ghUser{}
}

func issueCommentsToRawTimeline(comments []ghIssueComment) []rawTimelineItem {
	out := make([]rawTimelineItem, 0, len(comments))
	for idx, c := range comments {
		ts, ok := parseRFC3339Time(c.CreatedAt)
		id := fmt.Sprintf("comment-%d", idx)
		if c.ID > 0 {
			id = strconv.FormatInt(c.ID, 10)
		}
		out = append(out, rawTimelineItem{
			OccurredAt: ts,
			HasTime:    ok,
			OrigIndex:  idx,
			Entry: sliceTimelineEntry{
				ID:           id,
				EntryKind:    "comment",
				Author:       strings.TrimSpace(c.User.Login),
				AuthorAvatar: strings.TrimSpace(c.User.AvatarURL),
				Role:         normalizeAuthorAssociation(c.AuthorAssociation),
				CreatedAt:    formatTimelineDisplayTime(c.CreatedAt, ts, ok),
				Body:         c.Body,
				URL:          safeWebHTTPURL(c.HTMLURL),
			},
		})
	}
	return out
}

// ==============================
// 行级批注反挂、审阅撤销双向回填、精确归并与权威审阅汇总（design/0078 §10.2）
// ==============================

func cloneRawTimelineItems(items []rawTimelineItem) []rawTimelineItem {
	if len(items) == 0 {
		return nil
	}
	out := make([]rawTimelineItem, len(items))
	for i, it := range items {
		copied := it
		if len(it.Entry.InlineComments) > 0 {
			copied.Entry.InlineComments = append([]sliceReviewInlineComment(nil), it.Entry.InlineComments...)
		}
		if len(it.Entry.Commits) > 0 {
			copied.Entry.Commits = append([]sliceTimelineCommitRef(nil), it.Entry.Commits...)
		}
		if it.Entry.Detail != nil {
			d := *it.Entry.Detail
			if len(d.Labels) > 0 {
				d.Labels = append([]sliceTimelineLabelRef(nil), d.Labels...)
			}
			if len(d.Targets) > 0 {
				d.Targets = append([]sliceTimelineActorRef(nil), d.Targets...)
			}
			if d.Source != nil {
				s := *d.Source
				d.Source = &s
			}
			copied.Entry.Detail = &d
		}
		if it.CommitItem != nil {
			c := *it.CommitItem
			copied.CommitItem = &c
		}
		out[i] = copied
	}
	return out
}

// attachReviewInlineComments 按 PullRequestReviewID 以 O(N) 将行级审阅批注反挂至对应 review 卡片；
// 对未归属正式审阅的独立行级评论（PullRequestReviewID <= 0，如直接调用行批注接口创建）自动合成为独立审阅条目，
// 避免在概览讨论流中被静默丢弃或导致 #discussion_r* 定位落空。
func attachReviewInlineComments(items []rawTimelineItem, reviewComments []ghReviewComment) []rawTimelineItem {
	if len(reviewComments) == 0 {
		return items
	}
	byReviewID := make(map[int64][]sliceReviewInlineComment)
	var standalone []rawTimelineItem
	for _, rc := range reviewComments {
		side := "additions"
		if strings.EqualFold(rc.Side, "LEFT") || strings.EqualFold(rc.Side, "DELETIONS") {
			side = "deletions"
		}
		line := rc.Line
		if line <= 0 {
			line = rc.OriginalLine
		}
		if line <= 0 {
			line = 1
		}
		startLine := 0
		if rc.StartLine > 0 && rc.StartLine != line {
			startLine = rc.StartLine
		}
		ts, ok := parseRFC3339Time(rc.CreatedAt)
		inline := sliceReviewInlineComment{
			ID:           strconv.FormatInt(rc.ID, 10),
			Path:         strings.TrimSpace(rc.Path),
			Line:         line,
			StartLine:    startLine,
			Side:         side,
			Author:       strings.TrimSpace(rc.User.Login),
			AuthorAvatar: strings.TrimSpace(rc.User.AvatarURL),
			CreatedAt:    formatTimelineDisplayTime(rc.CreatedAt, ts, ok),
			Body:         rc.Body,
			Resolved:     rc.Resolved,
			Outdated:     rc.Outdated,
			URL:          safeWebHTTPURL(rc.HTMLURL),
		}
		if rc.PullRequestReviewID <= 0 {
			if len(standalone) >= maxReviewInlineComments {
				continue
			}
			standalone = append(standalone, rawTimelineItem{
				OccurredAt: ts,
				HasTime:    ok,
				OrigIndex:  len(items) + len(standalone),
				Entry: sliceTimelineEntry{
					ID:             fmt.Sprintf("review-standalone-%d", rc.ID),
					EntryKind:      "review",
					Author:         inline.Author,
					AuthorAvatar:   inline.AuthorAvatar,
					CreatedAt:      inline.CreatedAt,
					State:          "COMMENTED",
					URL:            inline.URL,
					InlineComments: []sliceReviewInlineComment{inline},
				},
			})
			continue
		}
		if len(byReviewID[rc.PullRequestReviewID]) >= maxReviewInlineComments {
			continue
		}
		byReviewID[rc.PullRequestReviewID] = append(byReviewID[rc.PullRequestReviewID], inline)
	}
	if len(byReviewID) > 0 {
		for i := range items {
			if items[i].Entry.EntryKind == "review" && items[i].ReviewDatabaseID > 0 {
				if attached := byReviewID[items[i].ReviewDatabaseID]; len(attached) > 0 {
					items[i].Entry.InlineComments = attached
				}
			}
		}
	}
	if len(standalone) > 0 {
		items = append(items, standalone...)
		sort.SliceStable(items, func(i, j int) bool {
			if items[i].HasTime && items[j].HasTime {
				if !items[i].OccurredAt.Equal(items[j].OccurredAt) {
					return items[i].OccurredAt.Before(items[j].OccurredAt)
				}
			}
			return items[i].OrigIndex < items[j].OrigIndex
		})
	}
	return items
}

// backfillReviewDismissals 建立 reviewID -> *sliceTimelineEntry 索引，遍历 review_dismissed 事件时
// 双向回填 review 卡片的 dismissedBy/dismissalMessage 与 REST 事件的 reviewAuthor。
func backfillReviewDismissals(items []rawTimelineItem, bundleReviews []ghPullRequestReview) {
	if len(items) == 0 {
		return
	}
	reviewByID := make(map[int64]*sliceTimelineEntry)
	for i := range items {
		if items[i].Entry.EntryKind == "review" && items[i].ReviewDatabaseID > 0 {
			reviewByID[items[i].ReviewDatabaseID] = &items[i].Entry
		}
	}
	fallbackAuthor := make(map[int64]string, len(bundleReviews))
	for _, rev := range bundleReviews {
		if rev.ID > 0 && strings.TrimSpace(rev.User.Login) != "" {
			fallbackAuthor[rev.ID] = strings.TrimSpace(rev.User.Login)
		}
	}
	for i := range items {
		if items[i].Entry.EntryKind != "event" || items[i].Entry.EventType != "review_dismissed" {
			continue
		}
		revID := items[i].ReviewDatabaseID
		if revID <= 0 {
			continue
		}
		ev := &items[i].Entry
		revEntry := reviewByID[revID]
		if revEntry != nil {
			if ev.Actor != "" && revEntry.DismissedBy == "" {
				revEntry.DismissedBy = ev.Actor
			}
			if ev.Detail != nil && ev.Detail.DismissalMessage != "" && revEntry.DismissalMessage == "" {
				revEntry.DismissalMessage = ev.Detail.DismissalMessage
			}
		}
		author := ""
		if ev.Detail != nil && ev.Detail.ReviewAuthor != "" {
			author = ev.Detail.ReviewAuthor
		} else if revEntry != nil && revEntry.Author != "" {
			author = revEntry.Author
		} else if fb := fallbackAuthor[revID]; fb != "" {
			author = fb
		}
		if author != "" {
			if ev.Detail == nil {
				ev.Detail = &sliceTimelineEventDetail{}
			}
			ev.Detail.ReviewAuthor = author
		}
	}
}

// compactTimelineEntries 基于完整 RFC3339 发生时刻完成正序排序、过滤空壳 COMMENTED / PENDING 审阅、
// 相邻提交归并为 commit_group 以及 <= 5 分钟同人同类低噪事件去重合并。
func compactTimelineEntries(items []rawTimelineItem) []sliceTimelineEntry {
	if len(items) == 0 {
		return make([]sliceTimelineEntry, 0)
	}

	// 为极少数缺失时间戳的条目继承相邻时间戳，确保比较器满足严格弱序。
	normalized := make([]rawTimelineItem, len(items))
	copy(normalized, items)
	var lastKnown time.Time
	hasLastKnown := false
	for i := range normalized {
		if normalized[i].HasTime {
			lastKnown = normalized[i].OccurredAt
			hasLastKnown = true
		} else if hasLastKnown {
			normalized[i].OccurredAt = lastKnown
			normalized[i].HasTime = true
		}
	}
	for i := len(normalized) - 1; i >= 0; i-- {
		if normalized[i].HasTime {
			lastKnown = normalized[i].OccurredAt
			hasLastKnown = true
		} else if hasLastKnown {
			normalized[i].OccurredAt = lastKnown
			normalized[i].HasTime = true
		}
	}

	sort.SliceStable(normalized, func(i, j int) bool {
		if normalized[i].HasTime && normalized[j].HasTime {
			if !normalized[i].OccurredAt.Equal(normalized[j].OccurredAt) {
				return normalized[i].OccurredAt.Before(normalized[j].OccurredAt)
			}
		}
		return normalized[i].OrigIndex < normalized[j].OrigIndex
	})

	// 过滤 PENDING 与空壳 COMMENTED 审阅；APPROVED / CHANGES_REQUESTED / DISMISSED 空正文亦保留。
	filtered := make([]rawTimelineItem, 0, len(normalized))
	for _, it := range normalized {
		if it.Entry.EntryKind == "review" {
			st := strings.ToUpper(strings.TrimSpace(it.RawReviewState))
			if st == "" {
				st = strings.ToUpper(strings.TrimSpace(it.Entry.State))
			}
			if st == "PENDING" {
				continue
			}
			if st != "APPROVED" && st != "CHANGES_REQUESTED" && st != "DISMISSED" {
				if strings.TrimSpace(it.Entry.Body) == "" && len(it.Entry.InlineComments) == 0 {
					continue
				}
			}
		}
		filtered = append(filtered, it)
	}

	out := make([]sliceTimelineEntry, 0, len(filtered))
	var (
		prevGroupStart time.Time
		prevHasStart   bool
	)

	for i := 0; i < len(filtered); {
		cur := filtered[i]
		if cur.CommitItem != nil {
			commits := make([]sliceTimelineCommitRef, 0, 4)
			actor := cur.Entry.Actor
			actorAvatar := cur.Entry.ActorAvatar
			firstShort := cur.CommitItem.ShortSHA
			lastDisplayTime := cur.Entry.CreatedAt
			for i < len(filtered) && filtered[i].CommitItem != nil {
				c := *filtered[i].CommitItem
				commits = append(commits, c)
				if actor == "" && c.Author != "" {
					actor = c.Author
				}
				if actorAvatar == "" && c.AuthorAvatar != "" {
					actorAvatar = c.AuthorAvatar
				}
				if c.CreatedAt != "" {
					lastDisplayTime = c.CreatedAt
				}
				i++
			}
			groupID := fmt.Sprintf("commits-%d", cur.OrigIndex)
			if firstShort != "" {
				groupID = "commits-" + firstShort
			}
			out = append(out, sliceTimelineEntry{
				ID:          groupID,
				EntryKind:   "commit_group",
				Actor:       actor,
				ActorAvatar: actorAvatar,
				CreatedAt:   lastDisplayTime,
				Commits:     commits,
			})
			prevHasStart = false
			continue
		}

		if cur.Entry.EntryKind == "event" && isMergeableTimelineEvent(cur.Entry.EventType) && len(out) > 0 {
			prev := &out[len(out)-1]
			if prev.EntryKind == "event" &&
				prev.EventType == cur.Entry.EventType &&
				strings.EqualFold(prev.Actor, cur.Entry.Actor) &&
				prevHasStart && cur.HasTime {
				delta := cur.OccurredAt.Sub(prevGroupStart)
				if delta >= 0 && delta <= timelineMergeWindow {
					mergeTimelineEventDetail(prev, cur.Entry)
					if cur.Entry.CreatedAt != "" {
						prev.CreatedAt = cur.Entry.CreatedAt
					}
					i++
					continue
				}
			}
		}

		out = append(out, cur.Entry)
		if cur.Entry.EntryKind == "event" && isMergeableTimelineEvent(cur.Entry.EventType) && cur.HasTime {
			prevGroupStart = cur.OccurredAt
			prevHasStart = true
		} else {
			prevHasStart = false
		}
		i++
	}

	// 确保最终输出的时间线锚点 ID 严格全局唯一。
	seenIDs := make(map[string]int, len(out))
	for i := range out {
		base := strings.TrimSpace(out[i].ID)
		if base == "" {
			base = fmt.Sprintf("tl-%d", i)
		}
		if cnt := seenIDs[base]; cnt > 0 {
			out[i].ID = fmt.Sprintf("%s-%d", base, cnt+1)
		} else {
			out[i].ID = base
		}
		seenIDs[base]++
	}
	return out
}

func isMergeableTimelineEvent(evType string) bool {
	switch evType {
	case "labeled", "unlabeled", "assigned", "unassigned", "review_requested", "review_request_removed":
		return true
	default:
		return false
	}
}

func mergeTimelineEventDetail(dst *sliceTimelineEntry, src sliceTimelineEntry) {
	if dst == nil || src.Detail == nil {
		return
	}
	if dst.Detail == nil {
		dst.Detail = &sliceTimelineEventDetail{}
	}
	for _, lb := range src.Detail.Labels {
		exists := false
		for _, cur := range dst.Detail.Labels {
			if strings.EqualFold(cur.Name, lb.Name) {
				exists = true
				break
			}
		}
		if !exists {
			dst.Detail.Labels = append(dst.Detail.Labels, lb)
		}
	}
	for _, tgt := range src.Detail.Targets {
		exists := false
		for _, cur := range dst.Detail.Targets {
			if cur.IsTeam == tgt.IsTeam && strings.EqualFold(cur.Login, tgt.Login) {
				exists = true
				break
			}
		}
		if !exists {
			dst.Detail.Targets = append(dst.Detail.Targets, tgt)
		}
	}
}

type foldedReviewer struct {
	login         string
	avatarURL     string
	isTeam        bool
	state         string
	submittedAt   string
	submittedTime time.Time
	hasTime       bool
	reviewID      int64
	hasOpinion    bool
	asCodeOwner   bool
	status        *ghUserStatus
}

// buildReviewsSummary 遵循 GitHub 权威审阅折叠语义汇总每位审阅者与待审阅人状态：
// 排除 PR 作者仅含 COMMENTED 的自评、禁止 COMMENTED 覆写既有意见裁决、合并待审阅人至 pending、
// 仅对真实存在于归并后 timeline[] 的审阅卡片填充 latestReviewAnchorId，并在 REST/匿名态精确推导裁决结论。
func buildReviewsSummary(
	loc string,
	pr *ghPullRequest,
	opinionatedReviews []ghPullRequestReview,
	allOrLatestReviews []ghPullRequestReview,
	requests []ghReviewRequest,
	timeline []sliceTimelineEntry,
) sliceReviewsSummary {
	return buildReviewsSummaryWithCodeOwners(loc, pr, opinionatedReviews, allOrLatestReviews, requests, timeline, nil)
}

func buildReviewsSummaryWithCodeOwners(
	loc string,
	pr *ghPullRequest,
	opinionatedReviews []ghPullRequestReview,
	allOrLatestReviews []ghPullRequestReview,
	requests []ghReviewRequest,
	timeline []sliceTimelineEntry,
	codeOwnerPaths map[string][]string,
) sliceReviewsSummary {
	validReviewAnchors := make(map[string]bool)
	for _, entry := range timeline {
		if entry.EntryKind == "review" && entry.ID != "" {
			validReviewAnchors[entry.ID] = true
		}
	}

	prAuthor := ""
	rawDecision := ""
	if pr != nil {
		prAuthor = strings.TrimSpace(pr.User.Login)
		rawDecision = strings.ToUpper(strings.TrimSpace(pr.ReviewDecision))
	}

	folded := foldAuthoritativeReviewers(prAuthor, opinionatedReviews, allOrLatestReviews, requests)

	reviewers := make([]sliceReviewerStatus, 0, len(folded))
	var approvedCount, changesRequestedCount, pendingCount int
	for _, f := range folded {
		switch f.state {
		case "approved":
			approvedCount++
		case "changes_requested":
			changesRequestedCount++
		case "pending":
			pendingCount++
		}
		anchorID := ""
		if f.state != "pending" && f.reviewID > 0 {
			cand := fmt.Sprintf("review-%d", f.reviewID)
			if validReviewAnchors[cand] {
				anchorID = cand
			}
		}
		matchedPaths := codeOwnerPaths[codeOwnerLookupKey(f.login, f.isTeam)]
		isCO := f.asCodeOwner || len(matchedPaths) > 0
		var statusBusy bool
		var statusEmoji, statusMsg string
		if f.status != nil {
			statusBusy = f.status.IndicatesLimitedAvailability
			statusEmoji = strings.TrimSpace(f.status.Emoji)
			statusMsg = strings.TrimSpace(f.status.Message)
		}
		reviewers = append(reviewers, sliceReviewerStatus{
			Login:                f.login,
			AvatarURL:            f.avatarURL,
			IsTeam:               f.isTeam,
			State:                f.state,
			SubmittedAt:          f.submittedAt,
			LatestReviewAnchorID: anchorID,
			IsCodeOwner:          isCO,
			CodeOwnerPaths:       matchedPaths,
			StatusBusy:           statusBusy,
			StatusEmoji:          statusEmoji,
			StatusMessage:        statusMsg,
		})
	}

	sort.Slice(reviewers, func(i, j int) bool {
		pi, pj := reviewerStateSortRank(reviewers[i].State), reviewerStateSortRank(reviewers[j].State)
		if pi != pj {
			return pi < pj
		}
		return strings.ToLower(reviewers[i].Login) < strings.ToLower(reviewers[j].Login)
	})

	decision := rawDecision
	if decision == "" {
		decision = deriveDecisionFromCounts(approvedCount, changesRequestedCount, pendingCount)
	}
	decisionLabel := ""
	if decision != "" {
		decisionLabel = formatReviewDecision(loc, decision)
	}

	return sliceReviewsSummary{
		Decision:              decision,
		DecisionLabel:         decisionLabel,
		ApprovedCount:         approvedCount,
		ChangesRequestedCount: changesRequestedCount,
		PendingCount:          pendingCount,
		Reviewers:             reviewers,
	}
}

func deriveReviewDecisionFromReviews(
	prAuthor string,
	opinionatedReviews []ghPullRequestReview,
	allOrLatestReviews []ghPullRequestReview,
	requests []ghReviewRequest,
) string {
	folded := foldAuthoritativeReviewers(prAuthor, opinionatedReviews, allOrLatestReviews, requests)
	var approvedCount, changesRequestedCount, pendingCount int
	for _, f := range folded {
		switch f.state {
		case "approved":
			approvedCount++
		case "changes_requested":
			changesRequestedCount++
		case "pending":
			pendingCount++
		}
	}
	return deriveDecisionFromCounts(approvedCount, changesRequestedCount, pendingCount)
}

func deriveDecisionFromCounts(approvedCount, changesRequestedCount, pendingCount int) string {
	switch {
	case changesRequestedCount > 0:
		return "CHANGES_REQUESTED"
	case approvedCount > 0 && pendingCount == 0:
		return "APPROVED"
	case pendingCount > 0:
		return "REVIEW_REQUIRED"
	default:
		return ""
	}
}

func foldAuthoritativeReviewers(
	prAuthor string,
	opinionatedReviews []ghPullRequestReview,
	allOrLatestReviews []ghPullRequestReview,
	requests []ghReviewRequest,
) map[string]*foldedReviewer {
	folded := make(map[string]*foldedReviewer)

	// 第一轮：以 latestOpinionatedReviews（GraphQL 权威意见裁决）优先建立基线。
	for _, rev := range sortReviewsChronologically(opinionatedReviews) {
		applyReviewToFolded(folded, prAuthor, rev, true)
	}
	// 第二轮：遍历 latestReviews 或 REST 全量 reviews；COMMENTED 绝不覆写既有意见裁决。
	for _, rev := range sortReviewsChronologically(allOrLatestReviews) {
		applyReviewToFolded(folded, prAuthor, rev, false)
	}
	// 第三轮：合并当前待审阅人（含 Re-requested 个人、团队与机器人），统一置为 pending。
	for _, req := range requests {
		login := strings.TrimSpace(req.Login)
		if login == "" {
			continue
		}
		key := strings.ToLower(login)
		if req.IsTeam {
			key = "team:" + key
		}
		if cur, ok := folded[key]; ok {
			cur.state = "pending"
			if cur.avatarURL == "" {
				cur.avatarURL = strings.TrimSpace(req.AvatarURL)
			}
			if req.AsCodeOwner {
				cur.asCodeOwner = true
			}
			if cur.status == nil && req.Status != nil {
				cur.status = req.Status
			}
		} else {
			folded[key] = &foldedReviewer{
				login:       login,
				avatarURL:   strings.TrimSpace(req.AvatarURL),
				isTeam:      req.IsTeam,
				state:       "pending",
				asCodeOwner: req.AsCodeOwner,
				status:      req.Status,
			}
		}
	}
	return folded
}

func sortReviewsChronologically(src []ghPullRequestReview) []ghPullRequestReview {
	if len(src) <= 1 {
		return src
	}
	out := append([]ghPullRequestReview(nil), src...)
	sort.SliceStable(out, func(i, j int) bool {
		ti, oki := parseRFC3339Time(out[i].SubmittedAt)
		tj, okj := parseRFC3339Time(out[j].SubmittedAt)
		if oki && okj && !ti.Equal(tj) {
			return ti.Before(tj)
		}
		if out[i].ID > 0 && out[j].ID > 0 && out[i].ID != out[j].ID {
			return out[i].ID < out[j].ID
		}
		return false
	})
	return out
}

func applyReviewToFolded(folded map[string]*foldedReviewer, prAuthor string, rev ghPullRequestReview, fromOpinionated bool) {
	login := strings.TrimSpace(rev.User.Login)
	if login == "" {
		return
	}
	rawState := strings.ToUpper(strings.TrimSpace(rev.State))
	if rawState == "" || rawState == "PENDING" {
		return
	}
	state := normalizeReviewStateLower(rawState)
	isOpinion := state == "approved" || state == "changes_requested" || state == "dismissed"
	if fromOpinionated && !isOpinion {
		return
	}
	ts, hasTime := parseRFC3339Time(rev.SubmittedAt)
	displayTime := formatTimelineDisplayTime(rev.SubmittedAt, ts, hasTime)
	key := strings.ToLower(login)

	if cur, exists := folded[key]; exists {
		if cur.avatarURL == "" {
			cur.avatarURL = strings.TrimSpace(rev.User.AvatarURL)
		}
		if cur.status == nil && rev.User.Status != nil {
			cur.status = rev.User.Status
		}
		if cur.hasOpinion && !isOpinion {
			return
		}
		if isOpinion {
			if !cur.hasOpinion || !cur.hasTime || !hasTime || !ts.Before(cur.submittedTime) {
				cur.state = state
				cur.submittedAt = displayTime
				cur.submittedTime = ts
				cur.hasTime = hasTime
				cur.reviewID = rev.ID
				cur.hasOpinion = true
			}
		} else {
			if !cur.hasTime || !hasTime || !ts.Before(cur.submittedTime) {
				cur.state = state
				cur.submittedAt = displayTime
				cur.submittedTime = ts
				cur.hasTime = hasTime
				cur.reviewID = rev.ID
			}
		}
		return
	}

	// 过滤 PR 作者本人仅含 COMMENTED 的自回复记录，避免污染右侧审阅者清单。
	if !isOpinion && prAuthor != "" && strings.EqualFold(login, prAuthor) {
		return
	}
	folded[key] = &foldedReviewer{
		login:         login,
		avatarURL:     strings.TrimSpace(rev.User.AvatarURL),
		state:         state,
		submittedAt:   displayTime,
		submittedTime: ts,
		hasTime:       hasTime,
		reviewID:      rev.ID,
		hasOpinion:    isOpinion,
		status:        rev.User.Status,
	}
}

func reviewerStateSortRank(state string) int {
	switch state {
	case "changes_requested":
		return 0
	case "approved":
		return 1
	case "pending":
		return 2
	case "commented":
		return 3
	case "dismissed":
		return 4
	default:
		return 5
	}
}

// collectTimelineAvatarURLs 汇总时间线各节点、审阅行批注、提交者、目标人与审阅者清单中的全部头像 URL，
// 交由 buildCachedAvatarMap 单次去重内联。
func collectTimelineAvatarURLs(timeline []sliceTimelineEntry, summary *sliceReviewsSummary) []string {
	urls := make([]string, 0, len(timeline)*2)
	add := func(u string) {
		if trimmed := strings.TrimSpace(u); trimmed != "" {
			urls = append(urls, trimmed)
		}
	}
	for _, entry := range timeline {
		add(entry.AuthorAvatar)
		add(entry.ActorAvatar)
		for _, ic := range entry.InlineComments {
			add(ic.AuthorAvatar)
		}
		for _, cm := range entry.Commits {
			add(cm.AuthorAvatar)
		}
		if entry.Detail != nil {
			for _, tgt := range entry.Detail.Targets {
				add(tgt.AvatarURL)
			}
		}
	}
	if summary != nil {
		for _, rev := range summary.Reviewers {
			add(rev.AvatarURL)
		}
	}
	return urls
}

// ==============================
// 私有时间、URL 与语义状态格式化辅助
// ==============================

func parseRFC3339Time(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	if parsed, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return parsed, true
	}
	if parsed, err := time.Parse(time.RFC3339, s); err == nil {
		return parsed, true
	}
	return time.Time{}, false
}

func formatTimelineDisplayTime(raw string, parsed time.Time, ok bool) string {
	if ok {
		// 统一透传带时区的规范 RFC3339 时间戳，由各端按用户本地时区与当前界面语言格式化（避免 UTC 8 小时偏移与语种错配）。
		return parsed.UTC().Format(time.RFC3339)
	}
	return canonicalISO8601(raw)
}

func normalizeReviewStateLower(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "APPROVED":
		return "approved"
	case "CHANGES_REQUESTED":
		return "changes_requested"
	case "DISMISSED":
		return "dismissed"
	default:
		return "commented"
	}
}

func formatReviewStateLabel(loc, state string) string {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "approved":
		return t(loc, "view.review_approved", nil)
	case "changes_requested":
		return t(loc, "view.review_changes_requested", nil)
	case "dismissed":
		return t(loc, "view.review_dismissed", nil)
	case "pending":
		return t(loc, "view.review_pending", nil)
	default:
		return t(loc, "view.review_commented", nil)
	}
}

func mapCommitRollupStateToTone(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "SUCCESS":
		return "done"
	case "FAILURE", "ERROR":
		return "destructive"
	case "PENDING", "EXPECTED":
		return "amber"
	default:
		return ""
	}
}

func normalizeGraphQLSourceState(typename, state string, merged, isDraft bool) string {
	if typename == "PullRequest" {
		if merged || strings.EqualFold(state, "MERGED") {
			return "merged"
		}
		if isDraft && strings.EqualFold(state, "OPEN") {
			return "draft"
		}
	}
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "merged":
		return "merged"
	case "closed":
		return "closed"
	case "draft":
		return "draft"
	default:
		return "open"
	}
}

func normalizeHexColor6(raw string) string {
	c := strings.TrimPrefix(strings.TrimSpace(raw), "#")
	if len(c) != 6 {
		return ""
	}
	for i := 0; i < 6; i++ {
		ch := c[i]
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')) {
			return ""
		}
	}
	return strings.ToLower(c)
}

func safeWebHTTPURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	u, err := url.Parse(s)
	if err != nil || u.User != nil {
		return ""
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return ""
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if host == "" || host == "api.github.com" || strings.HasPrefix(host, "api.") || strings.HasPrefix(u.Path, "/api/v3/") {
		return ""
	}
	return u.String()
}

// resolveSafeCommitLink 解析 REST commit_url（API 地址）或网页 URL 与 commit_id，
// 绝不透传 api.github.com 或 /api/v3/ 地址，统一输出安全网页 Commit 链接与 commit-<slug>@<sha> 视图 ID。
func resolveSafeCommitLink(commitSHA, rawCommitURL, fallbackOwner, fallbackRepo, webHost string) (sha, shortSHA, webURL, openViewID string) {
	owner := strings.TrimSpace(fallbackOwner)
	repo := strings.TrimSpace(fallbackRepo)
	sha = strings.TrimSpace(commitSHA)
	normWebHost := normalizeGitHubHostname(webHost)

	if trimmed := strings.TrimSpace(rawCommitURL); trimmed != "" {
		if parsed, ok := parseGitHubEntityURL(trimmed, normWebHost); ok && parsed.Kind == "commit" {
			owner, repo = parsed.Owner, parsed.Repo
			if sha == "" {
				sha = parsed.SHA
			}
			normWebHost = parsed.Host
		} else if u, err := url.Parse(trimmed); err == nil && (strings.EqualFold(u.Scheme, "https") || strings.EqualFold(u.Scheme, "http")) {
			segs := strings.Split(strings.Trim(u.Path, "/"), "/")
			// 匹配 /repos/{owner}/{repo}/commits/{sha} 或 /api/v3/repos/{owner}/{repo}/commits/{sha}。
			for i := 0; i+4 < len(segs); i++ {
				if segs[i] == "repos" && segs[i+3] == "commits" {
					o, r, ref := segs[i+1], segs[i+2], segs[i+4]
					if ghOwnerRepoRe.MatchString(o) && ghOwnerRepoRe.MatchString(r) {
						owner, repo = o, r
					}
					if sha == "" && ghCommitSHARe.MatchString(ref) {
						sha = ref
					}
					break
				}
			}
		}
	}

	if sha == "" || !ghCommitSHARe.MatchString(sha) {
		return "", "", "", ""
	}
	shortSHA = shortCommitSHA(sha)
	if ghOwnerRepoRe.MatchString(owner) && ghOwnerRepoRe.MatchString(repo) {
		slug := owner + "/" + repo
		webURL = fmt.Sprintf("https://%s/%s/commit/%s", normWebHost, slug, sha)
		openViewID = formatCommitViewID(slug, sha)
	}
	return sha, shortSHA, webURL, openViewID
}
