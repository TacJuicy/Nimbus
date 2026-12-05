import type { Metadata } from "next";
import "./style.css";

export const metadata: Metadata = {
  title: "Nimbus | Task orchestration",
  description: "Submit and monitor distributed computational tasks.",
};

export default function Layout({ children }: Readonly<{ children: React.ReactNode }>) {
  return <html lang="en"><body>{children}</body></html>;
}
