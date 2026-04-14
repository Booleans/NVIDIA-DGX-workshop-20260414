import { useEffect, useState } from "react";
import { api } from "../api/client.ts";
import AnomalyCard from "../components/AnomalyCard.tsx";
import TicketModal from "../components/TicketModal.tsx";
import type { AnomalyCandidate, Ticket } from "../types/index.ts";

export default function AnomalyInvestigation() {
  const [anomalies, setAnomalies] = useState<AnomalyCandidate[]>([]);
  const [ticketTarget, setTicketTarget] = useState<AnomalyCandidate | null>(null);
  const [recentTicket, setRecentTicket] = useState<Ticket | null>(null);

  useEffect(() => {
    api.get<AnomalyCandidate[]>("/anomalies").then(setAnomalies);
  }, []);

  return (
    <div className="section-gap">
      <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between" }}>
        <div>
          <h1 className="page-title">Anomaly Investigation</h1>
          <p className="page-subtitle">GPUs flagged for anomalous behavior, ranked by severity</p>
        </div>
        <div className="text-sm text-muted">{anomalies.length} anomaly candidates</div>
      </div>

      {recentTicket && (
        <div className="toast-success">
          <div>
            Ticket <span className="mono">{recentTicket.ticket_id}</span> created for {recentTicket.gpu_id}
          </div>
          <button onClick={() => setRecentTicket(null)} className="toast-dismiss">dismiss</button>
        </div>
      )}

      <div className="grid-3col">
        {anomalies.map((a) => (
          <div key={a.gpu_id}>
            <AnomalyCard anomaly={a} />
            <button
              onClick={() => setTicketTarget(a)}
              className="btn btn-outline-nvidia btn-full"
            >
              Create Maintenance Ticket
            </button>
          </div>
        ))}
      </div>

      {anomalies.length === 0 && (
        <div className="text-center py-16 text-muted">Loading anomaly candidates...</div>
      )}

      {ticketTarget && (
        <TicketModal
          gpuId={ticketTarget.gpu_id}
          clusterId={ticketTarget.cluster_id}
          onClose={() => setTicketTarget(null)}
          onCreated={(ticket) => {
            setRecentTicket(ticket);
            setTicketTarget(null);
          }}
        />
      )}
    </div>
  );
}
