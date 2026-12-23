package httpserver

import (
	"net/http"

	"github.com/anbturki/durarun/domain"
)

func runnerSocket(d Deps, url string) (domain.RunnerSocket, bool) {
	if d.Connections == nil {
		return domain.RunnerSocket{}, false
	}
	return d.Connections.Socket(url)
}

func handleListRunners(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		namespace := NamespaceOf(r)
		runners, err := d.Reader.ListRunners(r.Context(), namespace, r.URL.Query().Get("app"))
		if err != nil {
			WriteError(w, err)
			return
		}
		out := make([]runnerDTO, 0, len(runners))
		for _, rn := range runners {
			dto := toRunnerDTO(rn, d.RunnerKinds.KindOf(rn.URL))
			if socket, held := runnerSocket(d, rn.URL); held {
				dto.ConnectedAt, dto.InFlight = isoOrEmpty(&socket.ConnectedAt), socket.InFlight
			}
			out = append(out, dto)
		}
		WritePage(w, out, "")
	}
}
