import { useState } from "react";
import { X } from "lucide-react";
import { api } from "../api/client.ts";
import type { Ticket } from "../types/index.ts";

interface Props {
  gpuId: string;
  clusterId: string;
  onClose: () => void;
  onCreated: (ticket: Ticket) => void;
}

export default function TicketModal({ gpuId, clusterId, onClose, onCreated }: Props) {
  const [priority, setPriority] = useState("high");
  const [description, setDescription] = useState("");
  const [assignedTo, setAssignedTo] = useState("");
  const [submitting, setSubmitting] = useState(false);

  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    setSubmitting(true);
    try {
      const ticket = await api.post<Ticket>("/tickets", {
        gpu_id: gpuId,
        cluster_id: clusterId,
        priority,
        description,
        assigned_to: assignedTo || null,
      });
      onCreated(ticket);
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="modal-overlay">
      <div className="modal">
        <div className="modal-header">
          <h3>Create Maintenance Ticket</h3>
          <button onClick={onClose} className="icon-btn">
            <X style={{ width: 16, height: 16 }} />
          </button>
        </div>

        <form onSubmit={handleSubmit} className="modal-body">
          <div>
            <label className="form-label">GPU ID</label>
            <div className="form-static">{gpuId}</div>
          </div>

          <div>
            <label className="form-label">Priority</label>
            <select
              value={priority}
              onChange={(e) => setPriority(e.target.value)}
              className="form-select"
            >
              <option value="critical">Critical</option>
              <option value="high">High</option>
              <option value="medium">Medium</option>
              <option value="low">Low</option>
            </select>
          </div>

          <div>
            <label className="form-label">Description</label>
            <textarea
              value={description}
              onChange={(e) => setDescription(e.target.value)}
              required
              rows={3}
              className="form-textarea"
              placeholder="Describe the issue..."
            />
          </div>

          <div>
            <label className="form-label">Assign To</label>
            <input
              value={assignedTo}
              onChange={(e) => setAssignedTo(e.target.value)}
              className="form-input"
              placeholder="ops-team-alpha"
            />
          </div>

          <div className="btn-row">
            <button type="button" onClick={onClose} className="btn btn-secondary">
              Cancel
            </button>
            <button
              type="submit"
              disabled={submitting || !description}
              className="btn btn-nvidia"
            >
              {submitting ? "Creating..." : "Create Ticket"}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
