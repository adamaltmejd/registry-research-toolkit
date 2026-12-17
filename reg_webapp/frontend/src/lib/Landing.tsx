import type { ReactNode } from "react";
import { Tab, TabList, TabPanel, Tabs } from "react-aria-components";
import { catalogHref } from "./catalog";
import {
  CLASSIFICATIONS,
  CLASSIFICATIONS_LABEL,
  catalogRootChildren,
} from "./catalog_names";
import styles from "./Landing.module.css";
import { Skeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";
import { useCatalogRead } from "./use_store_read";

/** regkit.se's start page (frontend/DESIGN.md → "Start page"): the title,
 * the data holders, the toolkit's three parts and the install commands, as
 * panes on one centred grid. Static markup apart from the data holders. */
export function Landing() {
  return (
    <article className={styles.page}>
      <header className={styles.hero}>
        <h1 className={styles.title}>Register Research Toolkit</h1>
        <p className={styles.lead}>
          Tools for agent-assisted work on Swedish microdata.
        </p>
      </header>
      <DataHolders />
      <Parts />
      <Install />
    </article>
  );
}

/** The catalog's way in on the page: one link per data holder, in the
 * register column's order, then the classifications. */
function DataHolders() {
  const root = useCatalogRead(catalogRootChildren, undefined);
  return (
    <section
      className={styles.pane}
      aria-labelledby="holders-title"
      aria-busy={root.loading || undefined}
    >
      <div className={styles.paneHead}>
        <h2 id="holders-title">Browse by data holder</h2>
        <p>Or search for a register or variable at the top of the page.</p>
      </div>
      {root.loading ? (
        <Skeleton count={4} />
      ) : root.value === null ? (
        <StatusRow tone="error">
          The data holders did not load. Reload the page to try again.
        </StatusRow>
      ) : (
        <ul className={styles.holders}>
          {root.value.map((provider) => (
            <li key={provider.fqid}>
              <a href={catalogHref(provider.fqid)}>
                {provider.name ?? provider.fqid}
              </a>
              <span className={styles.count}>
                {provider.registers.length === 1
                  ? "1 register"
                  : `${provider.registers.length} registers`}
              </span>
            </li>
          ))}
          <li key={CLASSIFICATIONS}>
            <a href={catalogHref(CLASSIFICATIONS)}>{CLASSIFICATIONS_LABEL}</a>
          </li>
        </ul>
      )}
    </section>
  );
}

/** The three parts are the diagram: three panes joined by labelled arrows,
 * in a row where they fit and a column on a phone. */
function Parts() {
  return (
    <section aria-labelledby="parts">
      <h2 id="parts" className="visually-hidden">
        Three parts
      </h2>
      <div className={styles.parts}>
        <section className={`${styles.pane} ${styles.part}`}>
          <h3>Catalog</h3>
          <p>
            Metadata and documentation from SCB, Socialstyrelsen and other
            providers: registers, variables, value codes and years. It holds no
            personal data.
          </p>
          <p>
            Search it from the field at the top of the page, or browse a data
            holder above.
          </p>
          <p className={styles.more}>
            For agents, the MCP server: <code>https://regkit.se/mcp</code>
          </p>
        </section>
        <div className={styles.edge}>
          <span>metadata</span>
          <span className={styles.arrow} aria-hidden="true" />
        </div>
        <section className={`${styles.pane} ${styles.part}`}>
          <h3>Your computer</h3>
          <p>
            The plugin sets up a project folder around the data order,{" "}
            <code>project_data.json</code>, and makes mock data with the same
            tables, columns and codes as the real delivery.
          </p>
          <p>
            Your agent builds and tests the analysis on it and never sees the
            real data.
          </p>
          <p className={styles.more}>
            <a href="#install">Install</a>
          </p>
        </section>
        <div className={`${styles.edge} ${styles.both}`}>
          <span>code</span>
          <span className={styles.arrow} aria-hidden="true" />
          <span
            className={`${styles.arrow} ${styles.back}`}
            aria-hidden="true"
          />
          <span>approved results</span>
        </div>
        <section className={`${styles.pane} ${styles.part}`}>
          <h3>Data server</h3>
          <p>
            A human runs the code where the data is: on MONA, or on a private
            research server with the toolkit's runner.
          </p>
          <p>
            The export gate checks the results before anything leaves, and a
            human reviews them. Only approximate, aggregate results leave the
            server.
          </p>
          <p className={styles.more}>
            The gate follows the{" "}
            <a href="https://securedatagroup.org/sdc-handbook/">
              <cite>
                Handbook on Statistical Disclosure Control for Outputs
              </cite>
            </a>
            .
          </p>
        </section>
      </div>
    </section>
  );
}

/** One tab per agent: its commands, and a line under them where needed. */
function Install() {
  return (
    <section
      id="install"
      className={styles.pane}
      aria-labelledby="install-title"
    >
      <div className={styles.paneHead}>
        <h2 id="install-title">Install</h2>
        <p>The agent installs anything else it needs.</p>
      </div>
      <Tabs>
        <TabList aria-label="Agent" className={styles.tabList}>
          <Tab id="claude" className={styles.tab}>
            Claude Code
          </Tab>
          <Tab id="codex" className={styles.tab}>
            Codex
          </Tab>
          <Tab id="other" className={styles.tab}>
            Other agents
          </Tab>
        </TabList>
        <TabPanel id="claude" className={styles.panel}>
          <p>In a terminal:</p>
          <Commands label="Claude Code install commands">
            <code>
              claude plugin marketplace add
              adamaltmejd/registry-research-toolkit
            </code>
            <code>claude plugin install regkit@regkit</code>
          </Commands>
        </TabPanel>
        <TabPanel id="codex" className={styles.panel}>
          <p>In a terminal:</p>
          <Commands label="Codex install commands">
            <code>
              codex plugin marketplace add adamaltmejd/registry-research-toolkit
            </code>
            <code>codex plugin add regkit@registry-research-toolkit</code>
          </Commands>
        </TabPanel>
        <TabPanel id="other" className={styles.panel}>
          <p>Add the catalog as a remote MCP server:</p>
          <Commands label="MCP server URL">
            <code>https://regkit.se/mcp</code>
          </Commands>
          <p>
            This gives the agent the catalog only, without the plugin's skills
            for projects, mock data and the export gate.
          </p>
        </TabPanel>
      </Tabs>
    </section>
  );
}

/** A block of commands, one `<code>` per command with no text between them:
 * each is a line of its own, and a copy still reads as one line per command.
 * A command never wraps (a break at a hyphen reads as two words): the block
 * scrolls, so it is a named, focusable region a keyboard can scroll (axe
 * scrollable-region-focusable). */
function Commands({ label, children }: { label: string; children: ReactNode }) {
  return (
    // oxlint-disable-next-line jsx-a11y/no-noninteractive-tabindex -- a scrolling region must take focus to scroll by keyboard.
    <section className={styles.commands} tabIndex={0} aria-label={label}>
      <pre>{children}</pre>
    </section>
  );
}
