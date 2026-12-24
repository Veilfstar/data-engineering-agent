import type { Metadata } from "next";
import { LoginClient } from "./login-client";

export const metadata: Metadata = {
  title: "Sign in",
};

export default async function LoginPage({ searchParams }: {
  searchParams: Promise<{ verify?: string | string[]; reset?: string | string[] }>;
}) {
  const { verify, reset } = await searchParams;
  const emailToken = typeof verify === "string" ? verify : "";
  const resetToken = typeof reset === "string" ? reset : "";
  return <LoginClient key={emailToken || resetToken || "login"}
    initialMode={emailToken ? "verify" : resetToken ? "reset" : "login"}
    initialToken={emailToken || resetToken} />;
}
