import type { Reply } from "./client";
import s from "./style.module.css";

const attention = (
  [
    {
      title: "Run errors",
      counter: "errors",
      path: "runs",
      permission: "runs.read",
      infra: false,
      hint: "Failed requests and batches with failed children. Expand a batch to see which items need attention.",
      empty: "No requests with errors.",
    },
    {
      title: "Needs review",
      counter: "review",
      path: "runs",
      state: "NEEDS_REVIEW",
      permission: "runs.read",
      infra: false,
      hint: "Runs waiting for a decision on a step or compensation. Inspect the history before taking action.",
      empty: "No runs are waiting for review.",
    },
    {
      title: "History divergence",
      counter: "divergence",
      path: "runs",
      state: "NON_DETERMINISTIC",
      permission: "runs.read",
      infra: false,
      hint: "Replay produced a different command. Compare the workflow build with the recorded history.",
      empty: "No replay mismatches.",
    },
    {
      title: "Effect reviews",
      counter: "effects",
      path: "reviews",
      permission: "review.resolve",
      infra: false,
      hint: "Verify the outcome with the external service before recording a decision. This will resume the workflow.",
      empty: "No external effects need a decision.",
    },
    {
      title: "Delivery failures",
      counter: "delivery",
      path: "notifications",
      permission: "notifications.read",
      infra: false,
      hint: "Notifications that exhausted their delivery attempts. Check the receiving endpoint.",
      empty: "No notifications have exhausted their retries.",
    },
    {
      title: "No executor",
      counter: "unavailable",
      path: "queues",
      permission: "queues.read",
      infra: true,
      hint: "Queues in this namespace waiting for a compatible build, an active pool or a known route.",
      empty: "No queues are missing an executor.",
    },
    {
      title: "Overdue drains",
      counter: "drains",
      path: "workers",
      permission: "workers.read",
      infra: true,
      hint: "Workers in this namespace still draining past the deadline. Check their active attempts.",
      empty: "No workers are past their drain deadline.",
    },
  ] as const
).map((page) => ({ ...page, group: "Attention" as const }));

const infrastructure = (
  [
    {
      title: "Active build",
      path: "deployments/cloud",
      permission: "deployments.read",
      hint: "Check the build that receives new runs and the generation used to confirm changes.",
      empty: "No active build.",
    },
    {
      title: "Workers",
      path: "workers",
      permission: "workers.read",
      hint: "Compare worker sessions by queue, build and readiness. Draining stops a worker from taking new attempts.",
      empty: "No worker sessions.",
    },
    {
      title: "Capacity",
      path: "capacity",
      permission: "workers.read",
      hint: "Busy and available slots by queue and pool. Queue age starts when a command becomes eligible.",
      empty: "No pools or waiting commands.",
    },
    {
      title: "Queues",
      path: "queues",
      permission: "queues.read",
      hint: "Find waiting commands by queue and pool, then check what is holding them up.",
      empty: "No commands are waiting.",
    },
    {
      title: "Limits",
      path: "limits",
      permission: "limits.read",
      hint: "Compare reserved slots with each concurrency limit in this namespace.",
      empty: "No concurrency limits are configured.",
    },
    {
      title: "Log storage",
      path: "deployments/cloud",
      permission: "deployments.read",
      hint: "Track stored log volume and the thresholds for evicting older buffers.",
      empty: "Log storage metrics are unavailable.",
    },
  ] as const
).map((page) => ({ ...page, group: "Infrastructure" as const, infra: true }));

export type RunIssue = Extract<(typeof attention)[number], { path: "runs" }>;
export function sections(rights: string[], infra: string[]) {
  return {
    Attention: attention.filter((page) =>
      (page.infra ? infra : rights).includes(page.permission),
    ),
    Infrastructure: infrastructure.filter(
      (page) =>
        infra.includes(page.permission) &&
        (page.path !== "capacity" || infra.includes("queues.read")),
    ),
  };
}
export type Section = keyof ReturnType<typeof sections>;
export type SectionPage = ReturnType<typeof sections>[Section][number];

export function counter(item: SectionPage, counts?: Reply<"getAttention">) {
  const n = item.group === "Attention" && counts?.[item.counter];
  return n ? (n >= 100 ? "100+" : String(n)) : "";
}
export function SectionMenu({
  counts,
  group,
  items,
  active,
  select,
  expanded,
}: {
  counts?: Reply<"getAttention">;
  group: Section;
  items: readonly SectionPage[];
  active?: SectionPage;
  select: (item: SectionPage) => void;
  expanded: boolean;
}) {
  return (
    <nav
      id={group + "-pages"}
      className={s.sectionMenu}
      aria-label={group + " pages"}
      hidden={!expanded}
    >
      {items.map((item) => (
        <button
          type="button"
          key={item.title}
          aria-label={item.title}
          aria-description={counter(item, counts) || undefined}
          aria-current={active === item ? "page" : undefined}
          onClick={() => select(item)}
        >
          {item.title}
          {counter(item, counts) && (
            <span className={s.badge}>{counter(item, counts)}</span>
          )}
        </button>
      ))}
    </nav>
  );
}

export function EmptyAttention({ message }: { message: string }) {
  return (
    <div className={s.emptyAttention}>
      <span aria-hidden="true">✓</span>
      {message}
    </div>
  );
}
