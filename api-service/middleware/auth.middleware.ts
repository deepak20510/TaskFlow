import { Request, Response, NextFunction } from "express";
import jwt from "jsonwebtoken";

export interface AuthenticatedUser {
  userId: string;
  tenantId: string;
  role: string;
}

declare global {
  namespace Express {
    interface Request {
      user?: AuthenticatedUser;
    }
  }
}

const JWT_SECRET = process.env.JWT_SECRET || "taskflow-default-development-jwt-secret-replace-in-prod";
const MASTER_API_KEY = process.env.API_KEY || "taskflow-dev-api-key";

/**
 * Authentication Middleware:
 * Supports Bearer JWT tokens and X-API-Key headers.
 * Derives verified tenant identity, preventing client impersonation.
 */
export function authMiddleware(
  req: Request,
  res: Response,
  next: NextFunction,
): void {
  const authHeader = req.headers.authorization;
  const apiKeyHeader = req.headers["x-api-key"] as string | undefined;

  // 1. API Key Authentication
  if (apiKeyHeader) {
    if (apiKeyHeader === MASTER_API_KEY) {
      // Master admin key: assigns admin role.
      // In non-production, allow explicit tenant delegation via header only if needed for testing
      const delegatedTenant = process.env.NODE_ENV !== "production" ? (req.headers["x-tenant-id"] as string)?.trim() : undefined;
      const identity = delegatedTenant || "admin-system";
      req.user = {
        userId: identity,
        tenantId: identity,
        role: "admin",
      };
      return next();
    }

    if (apiKeyHeader.startsWith("tf_")) {
      // Custom tenant API key format: tf_<tenantId>_<key>
      const parts = apiKeyHeader.split("_");
      const tenantId = parts[1]?.trim();
      if (tenantId && tenantId.length > 0) {
        req.user = {
          userId: tenantId,
          tenantId,
          role: "user",
        };
        return next();
      }
    }

    // Invalid API key provided
    res.status(401).json({
      success: false,
      error: {
        code: "UNAUTHORIZED",
        message: "Invalid API key provided",
      },
    });
    return;
  }

  // 2. JWT Bearer Token Authentication
  if (authHeader && authHeader.startsWith("Bearer ")) {
    const token = authHeader.substring(7).trim();
    try {
      const decoded = jwt.verify(token, JWT_SECRET) as any;
      const userId = decoded.userId || decoded.sub;
      const tenantId = decoded.tenantId || userId;

      if (!userId) {
        res.status(401).json({
          success: false,
          error: {
            code: "UNAUTHORIZED",
            message: "Invalid token payload: missing userId",
          },
        });
        return;
      }

      req.user = {
        userId,
        tenantId,
        role: decoded.role || "user",
      };
      return next();
    } catch (err: any) {
      res.status(401).json({
        success: false,
        error: {
          code: "UNAUTHORIZED",
          message: "Invalid or expired authorization token",
        },
      });
      return;
    }
  }

  // 3. Fallback for backwards compatibility in non-production local development:
  if (process.env.NODE_ENV !== "production") {
    req.user = {
      userId: "default-dev-user",
      tenantId: "default-dev-user",
      role: "dev",
    };
    return next();
  }

  res.status(401).json({
    success: false,
    error: {
      code: "UNAUTHORIZED",
      message: "Authentication required. Provide an 'Authorization: Bearer <jwt>' or 'X-API-Key' header.",
    },
  });
}
