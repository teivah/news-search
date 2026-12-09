package ingest

import "testing"

func TestCanonicalize(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    string
		wantErr bool
	}{
		{
			name: "tracking params are dropped",
			raw:  "https://www.bbc.co.uk/sport/football/articles/cm93ren7vdx4o?at_medium=RSS&at_campaign=rss",
			want: "https://www.bbc.co.uk/sport/football/articles/cm93ren7vdx4o",
		},
		{
			name: "a param identifying the article is kept, in place",
			raw:  "https://abcnews.go.com/Politics/story?id=12345678&utm_source=rss",
			want: "https://abcnews.go.com/Politics/story?id=12345678",
		},
		{
			name: "the host is lowercased and the fragment dropped",
			raw:  " https://WWW.Example.com/News/Story#comments ",
			want: "https://www.example.com/News/Story",
		},
		{
			name:    "a link that isn't http(s) is refused",
			raw:     "mailto:news@example.com",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := canonicalize(tt.raw)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}
