package postgres

import (
	"fmt"

	"github.com/open-rails/user-intelligence/notify"
)

// readFilter is shared by lists, details, read and dismissal changes and
// workflow transitions, so no operation weakens the app boundary. Its one
// parameter is the store's app ID.
func (s *Store) readFilter(param int) string {
	return fmt.Sprintf(`AND NOT withdrawn AND ($%[1]d='' OR visibility='tenant' OR app_id=$%[1]d)`, param)
}

func (s *Store) visible(in notify.Input) bool {
	return s.appID == "" || in.Visibility == notify.VisibilityTenant || in.AppID == s.appID
}
