package httpserver

import "net/http"

type eraseNamespaceDataDTO struct {
	Runs             int64 `json:"runs"`
	Events           int64 `json:"events"`
	Deliveries       int64 `json:"deliveries"`
	SourceDeliveries int64 `json:"sourceDeliveries"`
	Approvals        int64 `json:"approvals"`
	ControlActions   int64 `json:"controlActions"`
	Schedules        int64 `json:"schedules"`
	Tokens           int64 `json:"tokens"`
	Total            int64 `json:"total"`
}

// handleEraseNamespaceData erases every row of the namespace in context; the namespace row
// itself stays, so a later ensure finds it.
func handleEraseNamespaceData(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		counts, err := d.Controller.EraseNamespaceData(r.Context())
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, eraseNamespaceDataDTO{
			Runs: counts.Runs, Events: counts.Events, Deliveries: counts.Deliveries,
			SourceDeliveries: counts.SourceDeliveries,
			Approvals:        counts.Approvals,
			ControlActions:   counts.ControlActions, Schedules: counts.Schedules, Tokens: counts.Tokens,
			Total: counts.Total,
		})
	}
}
