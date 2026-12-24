"use client";

import { useEffect, useState } from "react";
import { useRouter } from "next/navigation";
import { AuthFlow, type AuthMode } from "../../components/auth/auth-flow";
import { configApi } from "../../lib/config-api/client";

export function LoginClient({ initialMode = "login", initialToken = "" }: {
  initialMode?: AuthMode; initialToken?: string;
}) {
  const router = useRouter();
  const [registrationEnabled, setRegistrationEnabled] = useState(true);

  useEffect(() => {
    let cancelled = false;
    if (initialMode === "login") {
      void configApi.getMe().then(() => {
        if (!cancelled) router.replace("/data-tasks");
      }).catch(() => undefined);
    }
    void configApi.getAuthStatus().then((status) => {
      if (!cancelled) setRegistrationEnabled(status.registrationEnabled);
    }).catch(() => undefined);
    return () => {
      cancelled = true;
    };
  }, [initialMode, router]);

  return (
    <AuthFlow
      initialMode={initialMode}
      initialToken={initialToken}
      registrationEnabled={registrationEnabled}
      onAuthenticated={() => router.replace("/data-tasks")}
    />
  );
}
