/**
 * Auth routes — signup, login, session validation, logout.
 * 
 * Session management uses JWT tokens returned in response body
 * AND set as httpOnly cookies (dual strategy: browser uses cookies,
 * API clients use Bearer tokens).
 */

import type { FastifyInstance } from 'fastify';
import jwt from 'jsonwebtoken';
import { UserService } from '../services/user-service.js';
import { createAuthGuard, type SessionPayload } from '../middleware/auth-guard.js';
import type { Config } from '../config.js';

const userService = new UserService();

export async function authRoutes(app: FastifyInstance, config: Config): Promise<void> {
  const authGuard = createAuthGuard(config.sessionSecret);

  /**
   * POST /auth/signup
   * Creates a new user account and returns a session token.
   */
  app.post('/signup', async (request, reply) => {
    const { email, displayName, password } = request.body as {
      email?: string;
      displayName?: string;
      password?: string;
    };

    if (!email || !displayName || !password) {
      return reply.code(400).send({ error: 'email, displayName, and password are required' });
    }

    if (password.length < 6) {
      return reply.code(400).send({ error: 'Password must be at least 6 characters' });
    }

    try {
      const user = await userService.create({ email, displayName, password });

      const sessionPayload: SessionPayload = {
        sub: user.id,
        email: user.email,
        displayName: user.displayName,
        avatarColor: user.avatarColor,
      };

      const token = jwt.sign(sessionPayload, config.sessionSecret, {
        expiresIn: config.sessionTtlSeconds,
      });

      reply
        .setCookie('session', token, {
          httpOnly: true,
          secure: process.env.NODE_ENV === 'production',
          sameSite: 'lax',
          path: '/',
          maxAge: config.sessionTtlSeconds,
        })
        .code(201)
        .send({ token, user: { id: user.id, email: user.email, displayName: user.displayName, avatarColor: user.avatarColor } });
    } catch (err: unknown) {
      // Check for unique constraint violation (duplicate email)
      if ((err as { code?: string }).code === '23505') {
        return reply.code(409).send({ error: 'Email already registered' });
      }
      throw err;
    }
  });

  /**
   * POST /auth/login
   * Authenticates with email/password and returns a session token.
   */
  app.post('/login', async (request, reply) => {
    const { email, password } = request.body as {
      email?: string;
      password?: string;
    };

    if (!email || !password) {
      return reply.code(400).send({ error: 'email and password are required' });
    }

    const user = await userService.findByEmail(email);
    if (!user) {
      return reply.code(401).send({ error: 'Invalid credentials' });
    }

    const valid = await userService.verifyPassword(password, user.passwordHash);
    if (!valid) {
      return reply.code(401).send({ error: 'Invalid credentials' });
    }

    const sessionPayload: SessionPayload = {
      sub: user.id,
      email: user.email,
      displayName: user.displayName,
      avatarColor: user.avatarColor,
    };

    const token = jwt.sign(sessionPayload, config.sessionSecret, {
      expiresIn: config.sessionTtlSeconds,
    });

    reply
      .setCookie('session', token, {
        httpOnly: true,
        secure: process.env.NODE_ENV === 'production',
        sameSite: 'lax',
        path: '/',
        maxAge: config.sessionTtlSeconds,
      })
      .send({ token, user: { id: user.id, email: user.email, displayName: user.displayName, avatarColor: user.avatarColor } });
  });

  /**
   * GET /auth/session
   * Validates the current session and returns user info.
   */
  app.get('/session', { preHandler: authGuard }, async (request, reply) => {
    const user = request.user!;
    // Fetch fresh user data from DB to ensure it's current
    const dbUser = await userService.findById(user.sub);
    if (!dbUser) {
      return reply.code(401).send({ error: 'User not found' });
    }

    reply.send({
      user: {
        id: dbUser.id,
        email: dbUser.email,
        displayName: dbUser.displayName,
        avatarColor: dbUser.avatarColor,
      },
    });
  });

  /**
   * POST /auth/logout
   * Clears the session cookie.
   */
  app.post('/logout', async (_request, reply) => {
    reply
      .clearCookie('session', { path: '/' })
      .send({ ok: true });
  });
}
